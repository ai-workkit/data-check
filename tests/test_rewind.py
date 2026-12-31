import json
import struct
import time
from datetime import UTC, datetime

import pyarrow as pa
import pytest
from pyiceberg.catalog import Catalog

from data_check.cli import main
from data_check.errors import Undecidable
from data_check.flink import read_checkpoint_id, read_waiting_manifests
from data_check.kafka import read_offsets
from data_check.rewind import diagnose

DATA = pa.table({"id": pa.array([1, 2])})
JOB = "0123456789abcdef0123456789abcdef"
OTHER = "f" * 32


@pytest.fixture
def table(lake: Catalog):
    return lake.create_table("shop.orders", schema=DATA.schema)


def flink(table, checkpoint, operator="sink-a", job=JOB):
    table.append(
        DATA,
        snapshot_properties={
            "flink.job-id": job,
            "flink.operator-id": operator,
            "flink.max-committed-checkpoint-id": str(checkpoint),
        },
    )
    return table.current_snapshot().snapshot_id


def check(table, checkpoint, **options):
    options.setdefault("savepoint_jobs", [JOB])
    return diagnose(table.metadata, "lake.shop.orders", checkpoint, **options)


def test_nothing_after_the_savepoint_is_safe(table):
    flink(table, 3)
    result = check(table, 3, kafka_problems=[], savepoint_time=datetime.now(UTC))
    assert (result["verdict"], result["plan"], result["warnings"]) == ("safe", [], [])


def test_commits_after_the_savepoint_need_a_rollback_first(table):
    flink(table, 3)
    target = flink(table, 5)
    flink(table, 6)
    head = flink(table, 7)
    result = check(table, 5)
    assert result["verdict"] == "rollback_first"
    assert result["rollback_snapshot_id"] == target
    assert (result["commits_after_savepoint"], result["records_added_after_savepoint"]) == (2, 4)
    plan = "\n".join(result["plan"])
    assert f"CALL lake.system.rollback_to_snapshot('shop.orders', {target})" in plan
    assert str(head) in plan


def test_missing_checkpoint_number_is_reported(table):
    flink(table, 3)
    flink(table, 9)
    result = check(table, 5)
    assert result["verdict"] == "undecidable"
    assert "5로 커밋한 스냅샷이 없어" in result["doubts"][0]


def test_other_writer_blocks_the_rollback(table):
    flink(table, 3)
    flink(table, 4)
    table.append(DATA)
    result = check(table, 3)
    assert (result["verdict"], len(result["other_commits"])) == ("unsafe", 1)
    # 되돌려도 남는 커밋은 사라지지 않지만 같은 데이터를 쓴 것인지 알 수 없음
    flink(table, 5)
    assert check(table, 4)["verdict"] == "undecidable"
    assert check(table, 4, independent_writers=True)["verdict"] == "rollback_first"


def test_two_flink_writers_need_a_choice(table):
    flink(table, 3, "sink-a")
    flink(table, 8, "sink-b")
    flink(table, 4, "sink-a")
    with pytest.raises(Undecidable, match="여럿"):
        check(table, 3)
    assert check(table, 3, operator_id="sink-a")["verdict"] == "undecidable"
    assert check(table, 7, operator_id="sink-b")["verdict"] == "unsafe"
    with pytest.raises(Undecidable):
        check(table, 3, operator_id="sink-c")


def test_expired_and_absent_targets_block(table):
    flink(table, 5)
    assert "남아 있지 않음" in check(table, 3)["blockers"][0]
    first = table.current_snapshot().snapshot_id
    flink(table, 6)
    table.maintenance.expire_snapshots().by_id(first).commit()
    result = check(table, 5)
    assert result["verdict"] == "unsafe"
    assert "남아 있지 않음" in result["blockers"][0]


def test_restarted_numbering_is_undecidable(table):
    flink(table, 9)
    flink(table, 2)
    with pytest.raises(Undecidable, match="줄어듦"):
        check(table, 5)


def test_tables_without_flink_history_are_undecidable(table):
    with pytest.raises(Undecidable):
        check(table, 1)
    table.append(DATA)
    with pytest.raises(Undecidable):
        check(table, 1)


def test_kafka_loss_blocks_even_without_commits(table):
    flink(table, 3)
    assert check(table, 3, kafka_problems=["orders-0: 지워짐"])["verdict"] == "unsafe"


def metadata(version=4, checkpoint=42, magic=0x4960672D):
    return struct.pack(">Iiq", magic, version, checkpoint) + b"rest"


def test_savepoint_header(tmp_path):
    (tmp_path / "_metadata").write_bytes(metadata())
    assert read_checkpoint_id(str(tmp_path)) == 42
    assert read_checkpoint_id(f"file://{tmp_path}/_metadata") == 42


@pytest.mark.parametrize(
    "content", [b"", metadata()[:15], metadata(magic=1), metadata(99), metadata(checkpoint=-1)]
)
def test_unreadable_savepoints_are_undecidable(tmp_path, content):
    (tmp_path / "_metadata").write_bytes(content)
    with pytest.raises(Undecidable):
        read_checkpoint_id(str(tmp_path))
    with pytest.raises(Undecidable):
        read_checkpoint_id("s3://bucket/savepoint")
    with pytest.raises(Undecidable):
        read_checkpoint_id(str(tmp_path / "none"))


@pytest.mark.parametrize(
    "content", ["", "[]", "{}", '{"t": {}}', '{"t": {"0": -1}}', '{"t": {"0": true}}', '{"t": {"x": 1}}']
)
def test_wrong_offset_files_are_undecidable(tmp_path, content):
    (tmp_path / "o.json").write_text(content)
    with pytest.raises(Undecidable):
        read_offsets(str(tmp_path / "o.json"))


def test_command_line_writes_both_reports(table, tmp_path, capsys):
    flink(table, 3)
    flink(table, 4)
    (tmp_path / "_metadata").write_bytes(metadata(checkpoint=3))
    files = ["--json", str(tmp_path / "r.json"), "--markdown", str(tmp_path / "r.md")]
    base = ["rewind", "--table", "lake.shop.orders", "--job-id", JOB, "--skip-kafka"]
    assert main([*base, "--savepoint", str(tmp_path), *files]) == 1
    result = json.loads((tmp_path / "r.json").read_text())
    assert result["verdict"] == "rollback_first"
    assert any("Kafka" in item for item in result["unchecked"])
    assert "표부터 되돌려야 함" in (tmp_path / "r.md").read_text()
    assert main([*base, "--checkpoint-id", "4"]) == 0
    assert main(["rewind", "--table", "none.a.b", "--skip-kafka", "--checkpoint-id", "4"]) == 2
    with pytest.raises(SystemExit) as stopped:
        main(["rewind", "--table", "lake.shop.orders", "--checkpoint-id", "4"])
    assert stopped.value.code == 2


def moment():
    """앞뒤 커밋과 밀리초 단위로 갈리는 시각."""
    time.sleep(0.005)
    now = datetime.now(UTC)
    time.sleep(0.005)
    return now


def test_time_settles_a_quiet_savepoint(table):
    flink(table, 3)
    now = moment()
    flink(table, 9)
    result = check(table, 5, savepoint_time=now, waiting={})
    assert (result["verdict"], len(result["warnings"])) == ("rollback_first", 1)
    assert check(table, 12, savepoint_time=moment(), waiting={})["verdict"] == "safe"
    assert check(table, 5, savepoint_time=now)["verdict"] == "undecidable"


def test_new_deployment_with_another_operator_is_not_safe(table):
    flink(table, 9, "old-uid")
    flink(table, 10, "old-uid")
    flink(table, 11, "new-uid")
    result = check(table, 10, operator_id="old-uid")
    assert (result["verdict"], len(result["other_commits"])) == ("undecidable", 1)
    assert check(table, 10, operator_id="old-uid", independent_writers=True)["verdict"] == "safe"


def test_restart_hidden_by_expired_snapshots_is_not_safe(table):
    flink(table, 500)
    old = table.current_snapshot().snapshot_id
    now = moment()
    flink(table, 1)
    flink(table, 2)
    table.maintenance.expire_snapshots().by_id(old).commit()
    assert check(table, 500)["verdict"] == "undecidable"
    assert "어긋나는" in check(table, 500, savepoint_time=now)["doubts"][0]


def test_deleted_waiting_manifests_block_the_rewind(table, tmp_path):
    flink(table, 3)
    now = moment()
    flink(table, 9)
    folder = f"{table.metadata.location}/metadata"
    name = f"{folder}/job-sink-00000-0-{{}}-00001.avro"
    # 앞의 길이 바이트가 글자로 보여도 경로만 뽑아야 함
    state = b"p" + name.format(3).encode() + b"\x02p" + name.format(5).encode() + b"\x00"
    (tmp_path / "_metadata").write_bytes(metadata(checkpoint=5) + state)
    assert read_waiting_manifests(str(tmp_path), [table.metadata.location]) == {
        name.format(3): 3, name.format(5): 5,
    }  # fmt: skip
    base = [
        "rewind",
        "--table",
        "lake.shop.orders",
        "--job-id",
        JOB,
        "--skip-kafka",
        "--savepoint",
        str(tmp_path),
    ]
    base += ["--savepoint-time", now.isoformat(), "--json", str(tmp_path / "r.json")]
    assert main(base) == 1
    result = json.loads((tmp_path / "r.json").read_text())
    assert (result["verdict"], result["plan"]) == ("unsafe", [])
    assert "임시 파일이 이미 지워짐" in result["blockers"][0]
    # 이미 커밋된 3번 파일은 없어도 됨
    with table.io.new_output(name.format(5)).create() as stream:
        stream.write(b"x")
    assert main(base) == 1
    assert json.loads((tmp_path / "r.json").read_text())["verdict"] == "rollback_first"


@pytest.mark.parametrize(
    ("manifest", "verdict"),
    [
        # savepoint를 만들 때 9번은 커밋 전이었고 그 뒤에 들어감
        (f"{JOB}-sink_a-00000-0-9-00001.avro", "rollback_first"),
        # 다른 작업, 다른 operator, 다른 번호의 파일은 근거가 아님
        (f"{OTHER}-sink_a-00000-0-9-00001.avro", "undecidable"),
        (f"{JOB}-sink_b-00000-0-9-00001.avro", "undecidable"),
        (f"{JOB}-sink_a-00000-0-8-00001.avro", "undecidable"),
        (None, "undecidable"),
    ],
)
def test_a_commit_the_savepoint_was_still_waiting_for_is_not_a_restart(table, tmp_path, manifest, verdict):
    flink(table, 8, "sink_a")
    now = moment()
    late = flink(table, 9, "sink_a")
    flink(table, 11, "sink_a")
    state = f"p{table.metadata.location}/metadata/{manifest}\x00".encode() if manifest else b""
    (tmp_path / "_metadata").write_bytes(metadata(checkpoint=10) + state)
    base = [
        "rewind",
        "--table",
        "lake.shop.orders",
        "--job-id",
        JOB,
        "--skip-kafka",
        "--savepoint",
        str(tmp_path),
    ]
    main([*base, "--savepoint-time", now.isoformat(), "--json", str(tmp_path / "r.json")])
    result = json.loads((tmp_path / "r.json").read_text())
    assert result["verdict"] == verdict
    if verdict == "rollback_first":
        assert (result["rollback_snapshot_id"], result["doubts"]) == (late, [])


def test_a_restart_is_not_hidden_by_one_waiting_manifest(table, tmp_path):
    flink(table, 500, "sink_a")
    old = table.current_snapshot().snapshot_id
    now = moment()
    for number in (8, 9):
        flink(table, number, "sink_a")
    table.maintenance.expire_snapshots().by_id(old).commit()
    state = f"p{table.metadata.location}/metadata/{JOB}-sink_a-00000-0-9-00001.avro\x00".encode()
    (tmp_path / "_metadata").write_bytes(metadata(checkpoint=10) + state)
    base = [
        "rewind",
        "--table",
        "lake.shop.orders",
        "--job-id",
        JOB,
        "--skip-kafka",
        "--savepoint",
        str(tmp_path),
    ]
    assert main([*base, "--savepoint-time", now.isoformat()]) == 2


def test_a_later_number_committed_before_the_savepoint_is_not_safe(table):
    flink(table, 10, "sink_a")
    flink(table, 11, "sink_a")
    now = moment()
    result = check(table, 10, savepoint_time=now)
    assert result["verdict"] == "undecidable" and "어긋나는" in result["doubts"][0]


def test_the_same_number_from_another_job_is_not_the_savepoint(table, tmp_path):
    for number in (8, 9):
        flink(table, number)
    flink(table, 10, job=OTHER)
    flink(table, 20, job=OTHER)
    result = check(table, 10)
    assert (result["verdict"], result["plan"]) == ("undecidable", [])
    assert OTHER in result["doubts"][0]
    unknown = check(table, 10, savepoint_jobs=[])
    assert unknown["verdict"] == "undecidable" and "--job-id" in unknown["doubts"][0]
    assert check(table, 10, savepoint_jobs=[OTHER[:6]])["verdict"] == "rollback_first"


@pytest.mark.parametrize(
    ("folder", "verdict"),
    [
        (f"savepoint-{JOB[:6]}-0a1b2c3d4e5f", 1),
        (f"savepoint-{OTHER[:6]}-0a1b2c3d4e5f", 2),
        (f"{JOB}/chk-3", 1),
        (f"{OTHER}/chk-3", 2),
        ("copied", 2),
    ],
)
def test_the_savepoint_folder_names_its_job(table, tmp_path, folder, verdict):
    flink(table, 3)
    flink(table, 4)
    (tmp_path / folder).mkdir(parents=True)
    (tmp_path / folder / "_metadata").write_bytes(metadata(checkpoint=3))
    base = ["rewind", "--table", "lake.shop.orders", "--skip-kafka", "--savepoint"]
    assert main([*base, str(tmp_path / folder)]) == verdict
    assert main([*base, str(tmp_path / folder / "_metadata")]) == verdict


def test_a_waiting_manifest_of_the_same_number_names_the_job(table, tmp_path):
    flink(table, 10)
    flink(table, 11)
    state = f"p{table.metadata.location}/metadata/{OTHER}-sink-a-00000-0-10-00001.avro\x00".encode()
    (tmp_path / "_metadata").write_bytes(metadata(checkpoint=10) + state)
    base = ["rewind", "--table", "lake.shop.orders", "--skip-kafka", "--job-id", JOB, "--savepoint"]
    assert main([*base, str(tmp_path)]) == 2


@pytest.mark.parametrize("shared", ["000000", "ffffff"])
def test_a_shared_job_id_prefix_names_no_job(table, tmp_path, shared):
    writer = shared + "0123456789abcdef0123456789"
    flink(table, 3, job=writer)
    flink(table, 4, job=writer)
    folder = tmp_path / f"savepoint-{shared}-0a1b2c3d4e5f"
    folder.mkdir()
    (folder / "_metadata").write_bytes(metadata(checkpoint=3))
    base = ["rewind", "--table", "lake.shop.orders", "--skip-kafka", "--savepoint", str(folder)]
    assert main(base) == 2
    # 전체 job id를 알면 그것으로 견줌
    assert main([*base, "--job-id", writer]) == 1
    assert main([*base, "--job-id", shared + "f" * 26]) == 2


@pytest.mark.parametrize("given", [JOB[:6], JOB[:31], JOB + "0", "g" * 32, ""])
def test_a_partial_job_id_is_refused(given):
    base = ["rewind", "--table", "lake.shop.orders", "--skip-kafka", "--checkpoint-id", "3"]
    with pytest.raises(SystemExit) as stopped:
        main([*base, "--job-id", given])
    assert stopped.value.code == 2


def test_a_manifest_of_an_earlier_number_does_not_name_the_job(table, tmp_path):
    flink(table, 10)
    flink(table, 11)
    state = f"p{table.metadata.location}/metadata/{OTHER}-sink-a-00000-0-9-00001.avro\x00".encode()
    (tmp_path / "_metadata").write_bytes(metadata(checkpoint=10) + state)
    base = ["rewind", "--table", "lake.shop.orders", "--skip-kafka", "--job-id", JOB, "--savepoint"]
    assert main([*base, str(tmp_path)]) == 1


# 아래의 상태는 Flink release-2.1의 MetadataV2V3SerializerBase와 OperatorBackendSerializationProxy가
# 적는 차례로 만듦
SINKS = {"FlinkSink": "iceberg-files-committer-state", "IcebergSink": "streaming_committer_raw_states"}


def utf(text):
    return struct.pack(">H", len(text.encode())) + text.encode()


def inline(name, body, compressed=False, version=6):
    """`_metadata` 안에 든 상태. 앞에 형식 판, 압축 여부, 상태 이름이 있음."""
    data = struct.pack(">i?hB", version, compressed, 1, 0) + utf(name) + body
    return b"\x01" + utf("a-handle") + struct.pack(">i", len(data)) + data


def handle(name, stream, offsets=(80,), kind=4):
    """operator 상태의 자리. 상태 이름과 항목의 위치는 압축하지 않음."""
    out = struct.pack(">Bi", kind, 2)
    for state, places in (("other-state", (60, 70)), (name, offsets)):
        out += utf(state) + struct.pack(">Bi", 0, len(places))
        out += b"".join(struct.pack(">q", place) for place in places)
    if kind == 17:
        out += utf("file:/state/task") + utf("file:/state/shared") + b"\x00"
    return out + stream


def rewinding(table, tmp_path, state):
    """3번과 9번 커밋 사이의 5번 savepoint. 5번으로 쓴 커밋이 없어 savepoint의 상태로만 가릴 수 있음."""
    flink(table, 3)
    now = moment()
    flink(table, 9)
    (tmp_path / "_metadata").write_bytes(metadata(checkpoint=5) + state)
    command = ["rewind", "--table", "lake.shop.orders", "--job-id", JOB, "--skip-kafka", "--savepoint"]
    command += [str(tmp_path), "--savepoint-time", now.isoformat(), "--json", str(tmp_path / "r.json")]
    code = main(command)
    return code, json.loads((tmp_path / "r.json").read_text())


@pytest.mark.parametrize("name", SINKS.values(), ids=SINKS)
@pytest.mark.parametrize(
    ("stream", "why"),
    [
        (lambda name: inline(name, b"\xff\x06\x00\x00sNaPpY", compressed=True), "압축"),
        (lambda name: inline(name, b"", version=7), "모르는 형식"),
        (lambda name: b"\x06" + utf("0a1b-2c3d") + struct.pack(">q", 30000), "밖의 파일"),
        (lambda name: b"\x02" + struct.pack(">q", 30000) + utf("file:/state/chk-5/0a1b"), "밖의 파일"),
        (
            lambda name: b"\x0f" + struct.pack(">qqi", 0, 9, 0) + utf("file:/state/task/0a1b") + utf("id"),
            "밖의 파일",
        ),
    ],
    ids=["compressed", "newer", "relative", "absolute", "merged"],
)
def test_sink_state_that_cannot_be_read_is_not_taken_as_nothing_waiting(table, tmp_path, name, stream, why):
    kind = 17 if stream(name)[0] == 15 else 4
    code, result = rewinding(table, tmp_path, handle(name, stream(name), kind=kind))
    assert (code, result["verdict"], result["plan"]) == (2, "undecidable", [])
    assert len(result["doubts"]) == 1 and why in result["doubts"][0]


def test_one_unreadable_subtask_is_enough_to_doubt(table, tmp_path):
    name = SINKS["FlinkSink"]
    waiting = f"{table.metadata.location}/metadata/{JOB}-sink-a-00000-0-5-00001.avro"
    with table.io.new_output(waiting).create() as stream:
        stream.write(b"x")
    readable = handle(name, inline(name, b"p" + waiting.encode() + b"\x00"))
    hidden = handle(name, b"\x06" + utf("0a1b-2c3d") + struct.pack(">q", 30000))
    code, result = rewinding(table, tmp_path, readable + hidden)
    assert (code, result["verdict"]) == (2, "undecidable")


@pytest.mark.parametrize("name", SINKS.values(), ids=SINKS)
def test_readable_sink_state_with_nothing_waiting_still_says_so(table, tmp_path, name):
    # 다른 operator의 상태가 밖의 파일에 있거나 압축된 것은 상관없음
    source = handle("SourceReaderState", b"\x06" + utf("9f8e-7d6c") + struct.pack(">q", 30000))
    source += handle("SourceReaderState", inline("SourceReaderState", b"", compressed=True))
    # 항목이 없는 상태는 어디에 있어도 기다리는 것이 없음
    empty = handle(name, b"\x06" + utf("0a1b-2c3d") + struct.pack(">q", 30000), offsets=())
    code, result = rewinding(table, tmp_path, source + empty + handle(name, inline(name, b"\x00")))
    assert (code, result["verdict"], result["doubts"]) == (1, "rollback_first", [])
    assert len(result["warnings"]) == 1


@pytest.mark.parametrize(
    "state",
    [
        b"",
        handle("SourceReaderState", inline("SourceReaderState", b"")),
        # 이름은 있으나 아는 꼴이 아님
        b"\x2a" + utf(SINKS["FlinkSink"]) + b"\x00",
        handle(SINKS["FlinkSink"], b"\x2a"),
        handle(SINKS["FlinkSink"], inline(SINKS["FlinkSink"], b"abc"))[:-1],
    ],
    ids=["none", "another", "unknown", "unknown-stream", "cut"],
)
def test_a_savepoint_whose_sink_state_is_not_found_is_undecidable(table, tmp_path, state):
    code, result = rewinding(table, tmp_path, state)
    assert (code, result["verdict"]) == (2, "undecidable")
    assert "sink 상태" in result["doubts"][0]


def test_paths_broken_by_compression_are_not_taken_as_deleted_files(table, tmp_path):
    """압축은 앞에 나온 글을 가리키는 바이트로 바꿔, 경로처럼 보여도 실제 경로가 아닐 수 있음."""
    name = SINKS["FlinkSink"]
    broken = f"{table.metadata.location}/metadata/~{JOB}-sink-a-00000-0-5-00001.avro\x00".encode()
    code, result = rewinding(table, tmp_path, handle(name, inline(name, broken, compressed=True)))
    assert (code, result["verdict"], result["blockers"]) == (2, "undecidable", [])


def test_unreadable_state_does_not_matter_when_the_savepoint_number_was_committed(table, tmp_path):
    flink(table, 5)
    flink(table, 9)
    name = SINKS["IcebergSink"]
    state = handle(name, inline(name, b"", compressed=True))
    (tmp_path / "_metadata").write_bytes(metadata(checkpoint=5) + state)
    base = ["rewind", "--table", "lake.shop.orders", "--job-id", JOB, "--skip-kafka", "--savepoint"]
    assert main([*base, str(tmp_path)]) == 1
