import json
import threading
from dataclasses import replace
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

import pyarrow as pa
import pytest
from pyiceberg.catalog import Catalog

from data_check.cli import main
from data_check.errors import Undecidable
from data_check.flink import Job, read_job
from data_check.stall import diagnose

DATA = pa.table({"id": pa.array([1, 2])})
NAME = "lake.shop.orders"
JOB = "a" * 32
OLD = "b" * 32
V1 = "Source: in -> IcebergStreamWriter\nIcebergFilesCommitter -> Sink: IcebergSink lake.shop.orders"
V2 = "Source: in -> lake.shop.orders: Writer\nlake.shop.orders: Committer"
TRACE = (
    "java.lang.RuntimeException: secret-value\n"
    "\tat org.apache.iceberg.flink.sink.IcebergFilesCommitter.commitOperation(IcebergFilesCommitter.java:1)\n"
    "Caused by: java.lang.NumberFormatException: secret-value\n"
)


@pytest.fixture
def table(lake: Catalog):
    return lake.create_table("shop.orders", schema=DATA.schema)


def commit(table, checkpoint, job=JOB, data=True, operator="sink-a", branch="main"):
    table.append(
        DATA if data else DATA.slice(0, 0),
        snapshot_properties={
            "flink.job-id": job,
            "flink.operator-id": operator,
            "flink.max-committed-checkpoint-id": str(checkpoint),
        },
        branch=branch,
    )


def running(table, latest, **changes):
    """표를 방금 읽은 때에 도는 작업. 지금 있는 커밋보다 앞서 시작함."""
    snapshot = table.current_snapshot()
    now = (snapshot.timestamp_ms if snapshot else table.metadata.last_updated_ms) + 100_000
    job = Job(
        job_id=JOB,
        state="RUNNING",
        started_ms=now - 200_000,
        now_ms=now,
        operators=V1,
        interval_ms=2_000,
        timeout_ms=60_000,
        latest_id=latest,
        latest_ms=now - 1_000,
        restored_id=None,
        restored_ms=None,
        failed=0,
        errors=(),
    )
    return replace(job, **changes)


def check(table, job, **options):
    result = diagnose(table.metadata, NAME, job=job, **options)
    return result["verdict"], result["cause"], result


def nothing(after, before):
    return []


def something(after, before):
    return ["in-0"]


def test_recent_data_commit_is_committing(table):
    commit(table, 40)
    assert check(table, running(table, 41))[0] == "committing"


@pytest.fixture
def quiet(table, monkeypatch):
    """데이터를 커밋한 뒤 100초 지나 빈 커밋을 남긴 표."""
    now = [1_000_000_000_000]
    monkeypatch.setattr("time.time", lambda: now[0] / 1000)
    commit(table, 10)
    now[0] += 100_000
    commit(table, 20, data=False)
    return table


def test_an_idle_job_is_not_a_fault(quiet):
    windows = []

    def record(after, before):
        windows.append((after, before))
        return []

    verdict, cause, result = check(quiet, running(quiet, 21), find_input=record)
    assert (verdict, cause, result["input"]) == ("idle", None, "none")
    data, _ = quiet.metadata.snapshots
    assert windows == [(data.timestamp_ms + 7_000, running(quiet, 21).latest_ms - 7_000)]


def test_empty_commits_with_new_input_are_undecidable(quiet):
    verdict, _, result = check(quiet, running(quiet, 21), find_input=something)
    assert (verdict, result["input"]) == ("undecidable", "new")
    assert "in-0" in result["doubts"][0]
    assert check(quiet, running(quiet, 21))[0] == "undecidable"


def test_too_close_to_the_data_commit_is_not_called_idle(table):
    commit(table, 10)
    commit(table, 20, data=False)
    job = running(table, 21)
    at = table.current_snapshot().timestamp_ms + 1_000
    soon = replace(job, latest_ms=at, now_ms=at)
    assert check(table, soon, find_input=nothing)[0] == "undecidable"


@pytest.mark.parametrize(("operators", "word"), [(V1, "미룰"), (V2, "버림")])
def test_numbers_behind_the_table_stall(table, operators, word):
    commit(table, 500, OLD)
    job = running(table, 30, operators=operators, restored_id=10, restored_ms=0)
    verdict, cause, result = check(table, job, find_input=nothing)
    assert (verdict, cause) == ("stalled", "checkpoint_behind_table")
    assert result["checkpoints_without_commit"] == 20
    assert len(result["actions"]) == 1 and word in result["actions"][0]
    assert "471개" in result["actions"][0]


@pytest.mark.parametrize(("latest", "failed"), [(22, 0), (30, 8)])
def test_numbers_behind_need_enough_successful_checkpoints(table, latest, failed):
    commit(table, 500, OLD)
    assert check(table, running(table, latest, restored_id=10, failed=failed))[0] == "undecidable"


def test_a_fixed_job_id_does_not_hide_the_stall(table):
    commit(table, 5)
    commit(table, 500)
    later = table.current_snapshot().timestamp_ms + 60_000
    job = running(table, 30, operators=V2, started_ms=later, now_ms=later + 60_000, latest_ms=later + 60_000)
    assert check(table, job)[:2] == ("stalled", "checkpoint_behind_table")


def test_another_writer_with_higher_numbers_does_not_stall_a_live_job(table):
    commit(table, 30)
    commit(table, 500, OLD)
    assert check(table, running(table, 31, restored_id=10))[0] == "committing"
    assert check(table, running(table, 90, restored_id=10))[:2] == ("undecidable", None)


def test_a_silent_committer_without_a_cause_is_undecidable(table):
    commit(table, 10)
    verdict, cause, result = check(table, running(table, 40), find_input=something)
    assert (verdict, cause) == ("undecidable", None)
    assert "까닭을 가르지 못함" in result["doubts"][0]


def test_a_job_that_cannot_be_tied_to_the_table_is_not_called_stalled(table):
    commit(table, 500, OLD)
    job = running(table, 30, operators="lake.shop.orders_v2: Committer", restored_id=10)
    verdict, cause, result = check(table, job)
    assert (verdict, cause, result["actions"]) == ("undecidable", None, [])
    assert check(table, job, writes_table=True)[0] == "stalled"


def test_commits_on_another_branch_are_noticed(table):
    commit(table, 500, OLD)
    table.manage_snapshots().create_branch(table.current_snapshot().snapshot_id, "audit").commit()
    commit(table, 25, branch="audit")
    verdict, _, result = check(table, running(table, 30, restored_id=10))
    assert verdict == "undecidable" and "--branch" in result["doubts"][0]


def test_repeated_committer_errors_stall_without_leaking_the_message(table):
    commit(table, 10)
    when = table.current_snapshot().timestamp_ms
    errors = tuple((when + n, "java.lang.RuntimeException", TRACE) for n in (1, 2))
    verdict, cause, result = check(table, running(table, 11, errors=errors))
    assert (verdict, cause) == ("stalled", "commit_failing")
    assert "NumberFormatException" in result["reasons"][0]
    assert "secret-value" not in json.dumps(result)
    once = running(table, 11, errors=errors[:1])
    assert check(table, once)[0] == "committing"
    assert check(table, replace(once, state="RESTARTING"))[1] == "commit_failing"
    # 뒤에 커밋이 성공했으면 지난 일
    commit(table, 12)
    assert check(table, running(table, 13, errors=errors))[0] == "committing"


def test_the_first_commit_can_fail(table):
    errors = tuple((n, "x", TRACE) for n in (1, 2))
    assert check(table, running(table, 3, errors=errors))[1] == "commit_failing"


def test_checkpoint_problems(table):
    commit(table, 10)
    assert check(table, running(table, 11, interval_ms=None))[1] == "checkpoint_disabled"
    job = running(table, 11)
    old = replace(job, latest_ms=job.now_ms - 61_000, started_ms=job.now_ms - 100_000)
    assert check(table, old)[1] == "checkpoint_not_completing"
    # 방금 다시 시작했으면 아직 모름
    assert check(table, replace(old, restored_id=11, restored_ms=job.now_ms - 1_000))[0] == "undecidable"
    # checkpoint 사이를 길게 벌린 작업은 끝난 것이 오래돼도 정상
    assert check(table, replace(old, min_pause_ms=60_000))[0] == "committing"
    assert check(table, replace(job, state="CANCELED"))[:2] == ("undecidable", None)


SOURCE_ERROR = "java.lang.Exception\n\tat source\nCaused by: java.io.IOException: secret-value\n"
HOUR = 3_600_000


def failing_since(table, restored_ago, errors=15):
    """마지막 성공 checkpoint가 세 시간 전이고 그 뒤 계속 죽었다가 다시 뜨는 작업."""
    now = table.current_snapshot().timestamp_ms + 3 * HOUR
    return running(
        table,
        100,
        now_ms=now,
        started_ms=now - 24 * HOUR,
        latest_ms=now - 3 * HOUR,
        interval_ms=60_000,
        timeout_ms=600_000,
        failed=errors,
        restored_id=100,
        restored_ms=now - restored_ago,
        errors=tuple((now - n * 660_000, "x", SOURCE_ERROR) for n in range(1, errors + 1)),
    )


@pytest.mark.parametrize("restored_ago", [5_000, 590_000, 650_000])
@pytest.mark.parametrize("state", ["RUNNING", "RESTARTING"])
def test_a_job_that_keeps_restarting_is_stalled(table, restored_ago, state):
    commit(table, 100)
    job = replace(failing_since(table, restored_ago), state=state)
    verdict, cause, result = check(table, job, find_input=something)
    assert (verdict, cause) == ("stalled", "restart_loop")
    assert "IOException" in result["reasons"][0] and "secret-value" not in json.dumps(result)


def test_one_failure_is_not_yet_a_stall(table):
    commit(table, 100)
    assert check(table, failing_since(table, 5_000, errors=1))[0] == "undecidable"
    restarted = replace(failing_since(table, 5_000), errors=())
    assert check(table, restarted)[0] == "undecidable"
    # 다시 시작한 지 오래됐는데도 끝난 checkpoint가 없으면 막힘
    long_ago = replace(failing_since(table, HOUR), errors=())
    assert check(table, long_ago)[1] == "checkpoint_not_completing"
    job = failing_since(table, HOUR, errors=1)
    old = replace(job, errors=((job.now_ms - HOUR, "x", SOURCE_ERROR),), latest_ms=job.now_ms - HOUR - 1)
    assert check(table, old)[1] == "checkpoint_not_completing"


@pytest.mark.parametrize(
    ("pause", "age_minutes", "verdict"),
    [(240_000, 13, "committing"), (240_000, 15, "stalled"), (None, 11, "stalled")],
)
def test_a_long_pause_between_checkpoints_is_not_a_stall(table, pause, age_minutes, verdict):
    commit(table, 100)
    job = running(table, 100, interval_ms=60_000, timeout_ms=600_000, min_pause_ms=pause)
    job = replace(job, latest_ms=job.now_ms - age_minutes * 60_000, started_ms=job.now_ms - HOUR)
    assert check(table, job)[0] == verdict


def test_recent_failures_are_never_reported_as_committing(table):
    commit(table, 100)
    job = running(table, 100)
    errors = tuple((job.now_ms - n, "x", SOURCE_ERROR) for n in (100, 200))
    # 마지막 성공 뒤 checkpoint가 아직 나올 때가 아니면 모름, 지났으면 되풀이로 봄
    assert check(table, replace(job, errors=errors))[0] == "undecidable"
    late = replace(job, errors=errors, latest_ms=job.now_ms - 5_000)
    assert check(table, late)[1] == "restart_loop"
    again = replace(job, restored_id=100, restored_ms=job.now_ms - 500)
    assert check(table, again)[0] == "undecidable"
    # 다시 시작한 뒤 checkpoint가 성공했으면 지난 일
    assert check(table, replace(again, restored_ms=job.latest_ms - 500))[0] == "committing"


def test_an_old_commit_does_not_count_after_restarts(table):
    commit(table, 100)
    job = running(table, 130, restored_id=129, restored_ms=0)
    assert check(table, job)[0] == "undecidable"


def test_input_after_the_last_data_commit_is_looked_for(table):
    commit(table, 100)
    start = table.current_snapshot().timestamp_ms
    job = running(table, 103, now_ms=start + HOUR, latest_ms=start + HOUR, interval_ms=600_000)
    windows = []

    def record(after, before):
        windows.append((after, before))
        return ["in-0"]

    verdict, _, result = check(table, job, find_input=record)
    assert (verdict, result["input"]) == ("undecidable", "new")
    assert windows == [(start + 605_000, start + HOUR - 605_000)]
    verdict, _, result = check(table, job, find_input=nothing)
    assert (verdict, result["input"]) == ("committing", "none")
    verdict, _, result = check(table, job)
    assert verdict == "committing" and "확인하지 않음" in result["reasons"][0]
    # 바로 다음 checkpoint까지는 볼 것이 없음
    assert check(table, replace(job, latest_id=101), find_input=something)[0] == "committing"


def test_an_idle_verdict_covers_input_up_to_the_last_checkpoint(quiet):
    empty = quiet.current_snapshot().timestamp_ms
    arrived = empty + 60_000
    job = running(quiet, 29, now_ms=empty + HOUR, latest_ms=empty + HOUR)

    def find(after, before):
        return ["in-0"] if after <= arrived < before else []

    assert check(quiet, job, find_input=find)[0] == "undecidable"


def test_a_table_behind_the_job_is_not_called_behind(table):
    commit(table, 5, OLD)
    assert check(table, running(table, 30))[:2] == ("undecidable", None)


def test_several_writers_need_a_choice(table):
    commit(table, 10, OLD)
    commit(table, 500, OLD, operator="sink-b")
    with pytest.raises(Undecidable, match="여럿"):
        check(table, running(table, 30))
    assert check(table, running(table, 30, restored_id=5), operator_id="sink-b")[0] == "stalled"


def test_checkpoint_number_alone_sees_less(table):
    commit(table, 40)

    def check_number(number, **more):
        return diagnose(table.metadata, NAME, checkpoint_id=number, **more)

    assert check_number(41)["verdict"] == "committing"
    assert check_number(20)["verdict"] == "undecidable"
    assert check_number(20, restored_id=15)["verdict"] == "undecidable"
    result = check_number(20, restored_id=0)
    assert result["cause"] == "checkpoint_behind_table"
    assert any("RUNNING" in item for item in result["unchecked"])
    assert check_number(90)["verdict"] == "undecidable"
    # 이어받은 번호 앞의 커밋은 지난 실행의 것
    assert check_number(50, restored_id=45)["verdict"] == "undecidable"


def test_command_line_without_rest(table, tmp_path):
    commit(table, 40)
    base = ["stall", "--table", NAME, "--skip-kafka"]
    out = ["--json", str(tmp_path / "s.json"), "--markdown", str(tmp_path / "s.md")]
    assert main([*base, "--checkpoint-id", "41", *out]) == 0
    assert "커밋 중" in (tmp_path / "s.md").read_text()
    assert main([*base, "--checkpoint-id", "20", "--restored-checkpoint-id", "0", *out]) == 1
    assert "커밋이 막힘" in (tmp_path / "s.md").read_text()
    assert main([*base, "--checkpoint-id", "20"]) == 2
    for wrong in (
        ["stall", "--table", NAME, "--checkpoint-id", "1"],
        [*base, "--flink-url", "http://x", "--restored-checkpoint-id", "1"],
        ["stall", "--table", NAME, "--checkpoint-id", "1", "--kafka-topic", "in"],
    ):
        with pytest.raises(SystemExit) as stopped:
            main(wrong)
        assert stopped.value.code == 2


@pytest.fixture
def rest():
    """Flink REST를 흉내 냄. 경로별 응답을 바꿔 가며 씀."""
    checkpoints = {
        "counts": {"failed": 1},
        "latest": {
            "completed": {"id": 9, "latest_ack_timestamp": 5_000},
            "restored": {"id": 7, "restore_timestamp": 1_000},
        },
    }
    answers = {
        "/jobs/overview": {"jobs": [{"jid": JOB, "name": "j", "state": "RUNNING"}]},
        f"/jobs/{JOB}": {
            "state": "RUNNING",
            "start-time": 500,
            "now": 6_000,
            "vertices": [{"name": "Source: in"}],
            "plan": {"nodes": [{"description": "IcebergFilesCommitter"}]},
        },
        f"/jobs/{JOB}/checkpoints/config": {"interval": 2_000, "timeout": 60_000},
        f"/jobs/{JOB}/checkpoints": checkpoints,
        f"/jobs/{JOB}/exceptions?maxExceptions=20": {
            "exceptionHistory": {
                "entries": [
                    {
                        "timestamp": 3_000,
                        "exceptionName": "a",
                        "stacktrace": "one",
                        "concurrentExceptions": [{"stacktrace": "two"}],
                    }
                ]
            }
        },
    }
    seen = []

    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            seen.append(self.headers.get("Authorization"))
            if self.path == "/moved/jobs/overview":
                self.send_response(302)
                self.send_header("Location", "/jobs/overview")
                self.end_headers()
                return
            if self.path not in answers:
                self.send_error(404)
                return
            self.send_response(200)
            self.end_headers()
            self.wfile.write(json.dumps(answers[self.path]).encode())

        def log_message(self, *arguments):
            pass

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    yield f"http://127.0.0.1:{server.server_port}", answers, seen
    server.shutdown()


def test_rest_reading(rest, tmp_path):
    url, answers, seen = rest
    (tmp_path / "h.json").write_text('{"Authorization": "Bearer t"}')
    job = read_job(url, headers=tmp_path / "h.json")
    assert (job.job_id, job.latest_id, job.restored_id, job.failed, job.interval_ms) == (JOB, 9, 7, 1, 2000)
    assert job.min_pause_ms is None
    assert job.errors == ((3000, "a", "one\ntwo"),)
    assert "IcebergFilesCommitter" in job.operators
    assert set(seen) == {"Bearer t"}
    answers[f"/jobs/{JOB}/checkpoints/config"] = {"interval": 2**63 - 1, "timeout": 60_000}
    assert read_job(url, JOB).interval_ms is None
    del answers[f"/jobs/{JOB}/checkpoints/config"]
    assert read_job(url, JOB).interval_ms is None
    answers["/jobs/overview"]["jobs"].append({"jid": OLD, "name": "k", "state": "RUNNING"})
    with pytest.raises(Undecidable, match="--job-id"):
        read_job(url)


@pytest.mark.parametrize("address", ["ftp://x", "http://user:pw@127.0.0.1:1", "localhost:8081"])
def test_bad_flink_addresses(address):
    with pytest.raises(Undecidable) as stopped:
        read_job(address)
    assert "pw" not in str(stopped.value)


def test_rest_failures_hide_the_address(rest, tmp_path):
    url, answers, _ = rest
    for address, job in ((f"{url}/moved", None), (url, OLD), ("http://127.0.0.1:1", None)):
        with pytest.raises(Undecidable) as stopped:
            read_job(address, job)
        assert "127.0.0.1" not in str(stopped.value)
    answers[f"/jobs/{JOB}"]["start-time"] = "secret-value"
    with pytest.raises(Undecidable) as stopped:
        read_job(url, JOB)
    assert "secret-value" not in str(stopped.value)
    with pytest.raises(Undecidable, match="32자리"):
        read_job(url, "../x")
    (tmp_path / "h.json").write_text('{"Authorization": 1}')
    with pytest.raises(Undecidable):
        read_job(url, headers=tmp_path / "h.json")
