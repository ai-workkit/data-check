"""실제 Flink로 되감기와 표 비교를 확인함. `sh e2e/up.sh` 뒤에 돌림.

표마다 같은 순서를 밟음: 100행 → savepoint → 100행 더 → 작업 중지 → 진단 → savepoint에서 다시 시작.
`naive` 표는 그대로 다시 시작하고, `rollback` 표는 진단이 알려 준 스냅샷으로 되돌린 뒤 다시 시작함.
`waiting` 표는 커밋을 기다리는 데이터를 품은 savepoint를 씀. `FlinkSink`는 되돌리면 작업이 시작되지 못함.

`unread`는 상태를 압축하거나 `_metadata` 밖의 파일에 둔 savepoint에서 커밋 대기 파일을 찾지 못한 것을
「없음」으로 보지 않는지 봄.

마지막의 `stall`은 커밋이 없는 작업을 만들어 `data-check stall`의 판정이 갈리는지 봄. 입력이 없어 조용한
작업, 번호가 뒤처져 막힌 작업, 커밋이 실패하는 작업, checkpoint가 없거나 끝나지 않는 작업.
"""

import json
import os
import re
import subprocess
import sys
import time
import urllib.request
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path

HERE = Path(__file__).parent
WORK = HERE / ".work"
os.environ |= {
    "PYICEBERG_CATALOG__LAKE__TYPE": "rest",
    "PYICEBERG_CATALOG__LAKE__URI": "http://127.0.0.1:8181",
    "PYICEBERG_CATALOG__LAKE__S3__ENDPOINT": "http://127.0.0.1:9090",
    "PYICEBERG_CATALOG__LAKE__S3__ACCESS_KEY_ID": "test",
    "PYICEBERG_CATALOG__LAKE__S3__SECRET_ACCESS_KEY": "test",
    "PYICEBERG_CATALOG__LAKE__S3__REGION": "us-east-1",
}

import duckdb  # noqa: E402
from confluent_kafka import Producer, TopicPartition  # noqa: E402
from confluent_kafka.admin import AdminClient, NewTopic  # noqa: E402
from pyiceberg.catalog import load_catalog  # noqa: E402

from data_check.flink import manifest_writer, read_checkpoint_id, read_waiting_manifests  # noqa: E402
from data_check.sources import open_source  # noqa: E402

KAFKA = "127.0.0.1:19092"
SETUP = """
CREATE CATALOG lake WITH ('type'='iceberg', 'catalog-type'='rest', 'uri'='http://catalog:8181',
  'io-impl'='org.apache.iceberg.aws.s3.S3FileIO', 's3.endpoint'='http://s3:9090',
  's3.path-style-access'='true');
CREATE TEMPORARY TABLE orders (id BIGINT, customer BIGINT, amount DECIMAL(12, 2)) WITH (
  'connector'='kafka', 'topic'='{topic}', 'properties.bootstrap.servers'='kafka:9092',
  'properties.group.id'='{name}', 'scan.startup.mode'='earliest-offset', 'format'='json'{bounded});
"""


def wait(what, condition, seconds=120):
    deadline = time.monotonic() + seconds
    while time.monotonic() < deadline:
        if value := condition():
            return value
        time.sleep(1)
    raise SystemExit(f"{seconds}초 안에 끝나지 않음: {what}")


def flink(path, body=None):
    data = None if body is None else json.dumps(body).encode()
    request = urllib.request.Request(
        f"http://127.0.0.1:8081{path}", data, {"Content-Type": "application/json"}
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        return json.load(response)


def sql(name, statements, settings="", bounded="", topic="orders", conf="/opt/flink/conf"):
    """SQL을 제출하고 마지막 작업의 번호를 냄."""
    file = WORK / "sql" / f"{name}.sql"
    file.write_text(settings + SETUP.format(name=name, bounded=bounded, topic=topic) + statements)
    done = subprocess.run(
        ["docker", "compose", "exec", "-T", "-e", f"FLINK_CONF_DIR={conf}", "jobmanager",
         "bin/sql-client.sh", "-f", f"/sql/{file.name}"],
        cwd=HERE, capture_output=True, text=True, timeout=180,
    )  # fmt: skip
    jobs = re.findall(r"Job ID: ([0-9a-f]{32})", done.stdout)
    if done.returncode or "[ERROR]" in done.stdout or not jobs:
        raise SystemExit(f"{name} 제출 실패\n{done.stdout[-3000:]}\n{done.stderr[-2000:]}")
    return jobs[-1]


def ids(table):
    """표의 id별 행 수."""
    connection = duckdb.connect()
    try:
        source = open_source(connection, f"iceberg:lake.shop.{table}", "t")
        return Counter(row[0] for row in connection.execute(f"SELECT id FROM {source.relation}").fetchall())
    except Exception as error:
        if "스냅샷이 없음" in str(error):
            return Counter()
        raise


def check(*arguments):
    file = WORK / f"result-{time.monotonic_ns()}.json"
    done = subprocess.run(
        [sys.executable, "-m", "data_check.cli", *arguments, "--json", str(file)],
        capture_output=True, text=True,
    )  # fmt: skip
    return done.returncode, json.loads(file.read_text())


def produce(first, last, topic="orders"):
    producer = Producer({"bootstrap.servers": KAFKA})
    for i in range(first, last + 1):
        value = {"id": i, "customer": i % 10, "amount": round(i * 1.37, 2)}
        producer.produce(topic, json.dumps(value).encode(), partition=0)
    if producer.flush(30):
        raise SystemExit("Kafka에 다 쓰지 못함")


def numbers(table):
    from data_check.rewind import history
    from data_check.sources import load_iceberg

    commits = history(load_iceberg(f"lake.shop.{table}").metadata, "main")
    return [int(n) for c in commits if (n := c.summary.get("flink.max-committed-checkpoint-id"))]


def recorded_writers(table):
    """표의 커밋에 적힌 (job id, operator id)."""
    from data_check.rewind import history
    from data_check.sources import load_iceberg

    commits = history(load_iceberg(f"lake.shop.{table}").metadata, "main")
    return {
        (c.summary["flink.job-id"], c.summary["flink.operator-id"])
        for c in commits
        if "flink.job-id" in c.summary
    }


def expect(condition, message):
    if not condition:
        raise SystemExit(f"기대와 다름: {message}")


INSERT = "INSERT INTO lake.shop.{table} SELECT id, customer, amount FROM orders;"


def settings(version, savepoint=None):
    text = f"SET 'table.exec.iceberg.use-v2-sink'='{str(version == 'v2').lower()}';\n"
    if savepoint:
        text += f"SET 'execution.state-recovery.path'='{savepoint}';\n"
    return text


def start(table):
    create = f"CREATE TABLE lake.shop.{table} (id BIGINT, customer BIGINT, amount DECIMAL(12, 2));\n"
    return sql(table, create + INSERT.format(table=table), settings(table[-2:]))


def savepoint_time(job, path):
    """Flink가 적은 savepoint 시작 시각."""
    # 통계는 몇 초 동안 캐시돼 앞서 만든 savepoint가 나올 수 있음
    latest = wait(
        "savepoint 시각",
        lambda: (
            (s := flink(f"/jobs/{job}/checkpoints")["latest"]["savepoint"])["external_path"] == path and s
        ),
    )
    return datetime.fromtimestamp(latest["trigger_timestamp"] / 1000, UTC).isoformat()


def savepoint(job):
    trigger = flink(f"/jobs/{job}/savepoints", {"cancel-job": False})["request-id"]
    result = wait(
        "savepoint",
        lambda: (s := flink(f"/jobs/{job}/savepoints/{trigger}"))["status"]["id"] == "COMPLETED" and s,
    )
    path = result["operation"]["location"]
    return path, savepoint_time(job, path)


def cancel(job):
    urllib.request.urlopen(
        urllib.request.Request(f"http://127.0.0.1:8081/jobs/{job}", method="PATCH"), timeout=30
    )
    wait("작업 중지", lambda: flink(f"/jobs/{job}")["state"] == "CANCELED")


def local(path):
    return str(WORK / "state" / path.removeprefix("file:/").lstrip("/").removeprefix("state/"))


def stuck(table, job):
    """커밋을 기다리던 파일이 지워진 savepoint로는 작업이 시작되지 못함을 확인함."""
    wait(f"{table} 실패", lambda: "NotFoundException" in json.dumps(flink(f"/jobs/{job}/exceptions")))
    expect(restarted(job) == 0, f"{table}이 시작됨")
    cancel(job)


def rewind(table, point):
    path, taken = point
    base = ["rewind", "--table", f"lake.shop.{table}", "--savepoint", local(path), "--savepoint-time", taken]
    code, result = check(*base, "--kafka-offsets", str(WORK / "offsets.json"), "--kafka-bootstrap", KAFKA)
    # IcebergSink는 savepoint가 품은 데이터를 savepoint 번호의 커밋으로 따로 남겨 되돌릴 수 있음
    expected = "unsafe" if table == "waiting_v1" else "rollback_first"
    expect((code, result["verdict"]) == (1, expected), result)
    if expected == "unsafe":
        expect("임시 파일이 이미 지워짐" in result["blockers"][0], result)
    if not table.startswith("naive"):
        from data_check.sources import load_iceberg

        opened = load_iceberg(f"lake.shop.{table}")
        opened.manage_snapshots().rollback_to_snapshot(result["rollback_snapshot_id"]).commit()
        code, again = check(*base, "--skip-kafka")
        if expected == "rollback_first":
            if table.startswith("rollback"):
                expect(sum(ids(table).values()) == 100, "되돌린 표는 100행")
            else:
                expect(result["kept_checkpoint_id"] == result["savepoint_checkpoint_id"], result)
            expect((code, again["verdict"]) == (0, "safe"), again)
        else:
            # 표를 먼저 되돌린 뒤에 물어도 막아야 함
            expect((code, again["verdict"]) == (1, "unsafe"), again)
    job = sql(f"{table}-again", INSERT.format(table=table), settings(table[-2:], path))
    return result, job


def restarted(job):
    counts = flink(f"/jobs/{job}/checkpoints")
    latest = counts["latest"]["completed"]
    return latest["id"] if latest else 0


def main():
    tables = [f"{way}_{version}" for way in ("naive", "rollback", "waiting") for version in ("v1", "v2")]
    pool = ThreadPoolExecutor(6)
    load_catalog("lake").create_namespace_if_not_exists("shop")
    # 변수에 담지 않으면 결과가 오기 전에 연결이 정리됨
    admin = AdminClient({"bootstrap.servers": KAFKA})
    admin.create_topics([NewTopic("orders", 1, 1)])["orders"].result(30)
    # 다른 토픽과 표만 쓰므로 되감기 시나리오와 함께 돌림
    side = ThreadPoolExecutor(1)
    redelivered = side.submit(redelivery, admin)
    (WORK / "offsets.json").write_text(json.dumps({"orders": {"0": 100}}))
    produce(1, 100)
    jobs = dict(zip(tables, pool.map(start, tables), strict=True))
    for table in tables:
        wait(f"{table} 100행", lambda t=table: sum(ids(t).values()) == 100)
    points = {table: savepoint(jobs[table]) for table in tables if not table.startswith("waiting")}
    held = {}
    # 표에 적히는 번호를 savepoint보다 충분히 앞서게 하려고 나눠 씀
    for first in range(101, 201, 10):
        produce(first, first + 9)
        time.sleep(0.5)
        for table in set(tables) - points.keys():
            # 커밋을 기다리는 데이터를 품은 savepoint가 나올 때까지 다시 만듦
            point = savepoint(jobs[table])
            # 앞 번호의 manifest만 품은 savepoint는 그 커밋이 진행 중이던 것이라 이 시나리오가 아님.
            # 제 번호의 데이터를 품어야 다음 checkpoint가 커밋함
            found = read_waiting_manifests(local(point[0]), [f"s3://lake/shop/{table}"])
            if read_checkpoint_id(local(point[0])) in found.values():
                points[table] = point
                held[table] = {manifest_writer(path) for path in found}
        for table in tables:
            wait(f"{table} {first + 9}행", lambda t=table, n=first + 9: sum(ids(t).values()) == n)
    expect(points.keys() == set(tables), "커밋을 기다리는 데이터를 품은 savepoint를 만들지 못함")
    # rewind는 manifest 파일 이름의 job id와 operator id로 늦은 커밋을 가림. 실제 표의 기록과 같아야 함
    for table, writers in held.items():
        expect(writers == recorded_writers(table), f"{table}: {writers} != {recorded_writers(table)}")
    list(pool.map(cancel, jobs.values()))
    outcomes = dict(zip(tables, pool.map(lambda t: rewind(t, points[t]), tables), strict=True))
    stuck("waiting_v1", outcomes.pop("waiting_v1")[1])
    tables = list(outcomes)
    produce(201, 220)

    def measure(table, result, job):
        """표에 적힌 마지막 번호를 넘기기 전(멈춤 구간)과 넘긴 뒤의 행 수를 잼."""
        last = result["latest_committed_checkpoint_id"]
        before = []
        wait(f"{table} 다시 시작", lambda: restarted(job) > 0)
        while restarted(job) <= last + 3:
            rows = sum(ids(table).values())
            # 행을 센 뒤에도 번호를 넘기지 않았을 때만 멈춤 구간의 값으로 침
            if restarted(job) < last:
                before.append(rows)
            time.sleep(1)
        time.sleep(3)
        found = ids(table)
        cancel(job)
        return {
            "savepoint": result["savepoint_checkpoint_id"],
            "last_committed": last,
            "rows_before_passing_last": before[-1] if before else None,
            "rows": sum(found.values()),
            "missing": [i for i in range(1, 221) if not found[i]],
            "doubled": sum(1 for i in found if found[i] > 1),
        }

    measured = dict(
        zip(tables, pool.map(lambda t, o: measure(t, *o), tables, outcomes.values()), strict=True)
    )
    print(json.dumps(measured, ensure_ascii=False, indent=2))
    (WORK / "measured.json").write_text(json.dumps(measured, indent=2))
    for table in ("rollback_v1", "rollback_v2", "waiting_v2"):
        good = measured[table]
        expect(good["rows"] == 220 and not good["missing"] and not good["doubled"], good)
    for version in ("v1", "v2"):
        bad = measured[f"naive_{version}"]
        expect((bad["rows"], bad["doubled"], bad["missing"]) == (320, 100, []), bad)
    # FlinkSink는 지난 번호를 넘길 때까지 커밋을 미루고, IcebergSink는 바로 한 번 더 씀
    expect(measured["naive_v1"]["rows_before_passing_last"] == 200, measured["naive_v1"])
    expect(measured["naive_v2"]["rows_before_passing_last"] == 320, measured["naive_v2"])

    until = TopicPartition("orders", 0, 150)
    admin.delete_records([until])[until].result(30)
    code, result = check(
        "rewind", "--table", "lake.shop.rollback_v1", "--checkpoint-id", "1000000",
        "--savepoint-time", datetime.now(UTC).isoformat(),
        "--kafka-offsets", str(WORK / "offsets.json"), "--kafka-bootstrap", KAFKA,
    )  # fmt: skip
    expect((code, result["verdict"]) == (1, "unsafe") and "100부터 149까지" in result["blockers"][0], result)
    replay()
    # stall은 slot을 거의 다 쓰고 클러스터를 다시 띄우므로 먼저 끝나야 함
    redelivered.result()
    unread(admin)
    stall(admin)


UNREAD_TOPIC = "unread_in"


def unread(admin):
    """커밋 대기 파일을 찾을 수 없는 savepoint는 「표부터 되돌려야 함」이 아니라 판정 불가여야 함."""
    admin.create_topics([NewTopic(UNREAD_TOPIC, 1, 1)])[UNREAD_TOPIC].result(30)
    produce(1, 100, UNREAD_TOPIC)
    ways = {
        "compressed": ("SET 'execution.checkpointing.snapshot-compression'='true';\n", "압축돼 있음"),
        "outside": ("SET 'execution.checkpointing.data-inline-threshold'='0 b';\n", "밖의 파일에 있음"),
    }
    tables = {f"{way}_{version}": way for way in ways for version in ("v1", "v2")}

    def begin(table):
        create = f"CREATE TABLE lake.shop.{table} (id BIGINT, customer BIGINT, amount DECIMAL(12, 2));\n"
        text = settings(table[-2:]) + ways[tables[table]][0]
        return sql(table, create + INSERT.format(table=table), text, topic=UNREAD_TOPIC)

    pool = ThreadPoolExecutor(len(tables))
    jobs = dict(zip(tables, pool.map(begin, tables), strict=True))
    points = {}
    for last in range(100, 201, 10):
        for table in tables:
            wait(f"{table} {last}행", lambda t=table, n=last: sum(ids(t).values()) == n)
        # 빈 커밋이 마침 savepoint 번호로 남으면 상태를 볼 까닭이 없어 다시 만듦
        points = {
            table: point
            for table, point in points.items()
            if read_checkpoint_id(local(point[0])) not in numbers(table)
        }
        if points.keys() == tables.keys():
            break
        points |= {table: savepoint(jobs[table]) for table in tables.keys() - points.keys()}
        produce(last + 1, last + 10, UNREAD_TOPIC)
    expect(points.keys() == tables.keys(), "savepoint 번호로 쓴 커밋이 없는 savepoint를 만들지 못함")
    list(pool.map(cancel, jobs.values()))
    for table, (path, taken) in points.items():
        code, result = check(
            "rewind", "--table", f"lake.shop.{table}", "--savepoint", local(path),
            "--savepoint-time", taken, "--skip-kafka",
        )  # fmt: skip
        expect((code, result["verdict"], result["plan"]) == (2, "undecidable", []), result)
        expect(any(ways[tables[table]][1] in doubt for doubt in result["doubts"]), result)
    print("읽을 수 없는 상태: 압축과 밖의 파일 모두 판정 불가")


FIXED_JOB = "c0ffee" + "0" * 26
STALL_TOPIC = "stall_in"
PRINTED = set()


def commits(table, branch="main"):
    """표에 남은 Flink 커밋의 (checkpoint 번호, 데이터 파일 수). 새것부터."""
    from data_check.rewind import history
    from data_check.sources import load_iceberg

    metadata = load_iceberg(f"lake.shop.{table}").metadata
    if branch not in metadata.refs:
        return []
    return [
        (int(c.summary["flink.max-committed-checkpoint-id"]), int(c.summary.get("added-data-files", 0)))
        for c in history(metadata, branch)
        if "flink.max-committed-checkpoint-id" in c.summary
    ]


def diagnose(table, job, *extra):
    code, result = check(
        "stall", "--table", f"lake.shop.{table}", "--flink-url", "http://127.0.0.1:8081", "--job-id", job,
        "--kafka-topic", STALL_TOPIC, "--kafka-bootstrap", KAFKA, *extra,
    )  # fmt: skip
    line = json.dumps({table: [code, result]}, ensure_ascii=False)
    # 기다리는 동안 같은 판정이 되풀이되어, 판정이나 까닭이 바뀔 때만 적음
    seen = (table, job, result["verdict"], result.get("cause"))
    if seen not in PRINTED:
        PRINTED.add(seen)
        print(line, flush=True)
    return code, result


def outcome(table, job, *extra):
    code, result = diagnose(table, job, *extra)
    return code, result["verdict"], result.get("cause")


def conf_without_checkpoints():
    """checkpoint 간격이 빠진 Flink 설정 폴더. 0은 SET으로 줄 수 없어 제출하는 쪽의 설정에서 뺌."""
    target = "/tmp/no-checkpoint-conf"
    script = f"cp -r /opt/flink/conf {target} && sed -i '/interval: *2s/d' {target}/config.yaml"
    subprocess.run(
        ["docker", "compose", "exec", "-T", "jobmanager", "sh", "-c", script], cwd=HERE, check=True
    )
    return target


BROKEN_BRANCH = "audit"


def break_commits(table):
    """도는 작업이 쓰는 브랜치를 태그로 바꿈. Iceberg는 태그에 커밋하지 못해 다음 커밋부터 실패함."""
    from data_check.sources import load_iceberg

    name = f"lake.shop.{table}"
    opened = load_iceberg(name)
    head = opened.metadata.refs[BROKEN_BRANCH].snapshot_id
    opened.manage_snapshots().remove_branch(BROKEN_BRANCH).create_tag(head, BROKEN_BRANCH).commit()
    found = load_iceberg(name).metadata.refs[BROKEN_BRANCH].snapshot_ref_type
    expect(found == "tag", f"태그로 바뀌지 않음: {found}")


def by_offsets(table, job, position):
    """입력을 레코드 시각 대신 위치 파일로 확인함."""
    file = WORK / "stall-offsets.json"
    file.write_text(json.dumps({STALL_TOPIC: {"0": position}}))
    code, result = check(
        "stall", "--table", f"lake.shop.{table}", "--flink-url", "http://127.0.0.1:8081", "--job-id", job,
        "--kafka-offsets", str(file), "--kafka-bootstrap", KAFKA,
    )  # fmt: skip
    return code, result["verdict"], result["input"]


def submit(table, settings_text, create=True, where="", hint="", **options):
    statements = ""
    if create:
        statements = f"CREATE TABLE lake.shop.{table} (id BIGINT, customer BIGINT, amount DECIMAL(12, 2));\n"
    statements += INSERT.format(table=f"{table}{hint}").replace(";", f" {where};")
    name = table if create else f"{table}-again"
    return sql(name, statements, settings_text, topic=STALL_TOPIC, **options)


def cluster_up():
    try:
        return flink("/overview")["taskmanagers"] > 0
    except OSError:
        return False


def stall(admin):
    admin.create_topics([NewTopic(STALL_TOPIC, 1, 1)])[STALL_TOPIC].result(30)
    produce(1, 100, STALL_TOPIC)
    pool = ThreadPoolExecutor(8)
    fixed = f"SET '$internal.pipeline.job-id'='{FIXED_JOB}';\n"
    plans = {
        "idle_v1": {"settings_text": settings("v1")},
        "idle_v2": {"settings_text": settings("v2")},
        "filtered": {"settings_text": settings("v2"), "where": "WHERE id < 0"},
        "behind_v1": {"settings_text": settings("v1")},
        "reused_v2": {"settings_text": settings("v2") + fixed},
        "failing": {"settings_text": settings("v1"), "hint": f" /*+ OPTIONS('branch'='{BROKEN_BRANCH}') */"},
        "disabled": {"settings_text": settings("v1"), "conf": conf_without_checkpoints()},
        # 커밋이 되던 작업의 checkpoint 저장소를 나중에 망가뜨림
        "expiring": {
            "settings_text": settings("v1")
            + "SET 'execution.checkpointing.dir'='file:///state/broken';\n"
            + "SET 'execution.checkpointing.timeout'='1 s';\n"
            + "SET 'execution.checkpointing.tolerable-failed-checkpoints'='1000000';\n"
        },
        # 같은 고장을 tolerable 기본값(0)으로 겪으면 작업이 실패와 재시작을 되풀이함
        "restarting": {
            "settings_text": settings("v1") + "SET 'execution.checkpointing.dir'='file:///state/broken';\n"
        },
    }
    jobs = dict(zip(plans, pool.map(lambda t: submit(t, **plans[t]), plans), strict=True))
    expect(jobs["reused_v2"] == FIXED_JOB, f"job id를 고정하지 못함: {jobs['reused_v2']}")

    expect(outcome("disabled", jobs["disabled"]) == (1, "stalled", "checkpoint_disabled"), "checkpoint 끔")
    for table in ("expiring", "restarting"):
        wait(f"{table} 100행", lambda t=table: sum(ids(t).values()) == 100)
        directory = f"/state/broken/{jobs[table]}"
        subprocess.run(
            ["docker", "compose", "exec", "-T", "jobmanager", "sh", "-c",
             f"rm -rf {directory}; touch {directory}; test -f {directory}"],
            cwd=HERE, check=True,
        )  # fmt: skip
    wait("failing 첫 커밋", lambda: commits("failing", BROKEN_BRANCH))
    break_commits("failing")
    for table, cause, extra in (
        ("failing", "commit_failing", ("--branch", BROKEN_BRANCH)),
        ("expiring", "checkpoint_not_completing", ()),
        ("restarting", "restart_loop", ()),
    ):
        wait(
            f"{table} {cause}",
            lambda t=table, c=cause, e=extra: outcome(t, jobs[t], *e) == (1, "stalled", c),
            180,
        )

    for table in ("idle_v1", "idle_v2", "behind_v1", "reused_v2"):
        wait(f"{table} 100행", lambda t=table: sum(ids(t).values()) == 100)
    path, _ = savepoint(jobs["behind_v1"])
    taken = read_checkpoint_id(local(path))

    # 새 데이터가 없어도 커밋이 남아야 판정의 바탕이 성립함
    for table in ("idle_v1", "idle_v2"):
        data = next(number for number, files in commits(table) if files)
        wait(f"{table} 빈 커밋", lambda t=table, n=data: commits(t)[0][0] >= n + 10 and not commits(t)[0][1])
        code, result = diagnose(table, jobs[table])
        expect((code, result["verdict"], result["input"]) == (0, "idle", "none"), result)
    expect(diagnose("idle_v1", jobs["idle_v1"])[1]["sink"] == "FlinkSink", "sink 종류")
    expect(diagnose("idle_v2", jobs["idle_v2"])[1]["sink"] == "IcebergSink", "sink 종류")

    wait("filtered 빈 커밋", lambda: (c := commits("filtered")) and c[0][0] >= 20)
    code, result = diagnose("filtered", jobs["filtered"])
    expect((code, result["verdict"], result["input"]) == (2, "undecidable", "new"), result)
    expect(by_offsets("filtered", jobs["filtered"], 0) == (2, "undecidable", "new"), "위치 뒤에 입력이 있음")
    expect(by_offsets("idle_v1", jobs["idle_v1"], 100) == (0, "idle", "none"), "위치 뒤에 입력이 없음")

    wait("behind_v1 번호", lambda: commits("behind_v1")[0][0] >= taken + 50, 180)
    wait("reused_v2 번호", lambda: commits("reused_v2")[0][0] >= 40, 180)

    produce(101, 110, STALL_TOPIC)
    for table in ("idle_v1", "idle_v2"):
        wait(f"{table} 110행", lambda t=table: sum(ids(t).values()) == 110)
        expect(outcome(table, jobs[table]) == (0, "committing", None), "데이터를 커밋하는 작업")
    list(pool.map(cancel, jobs.values()))

    # FlinkSink: 옛 savepoint에서 다시 시작하면 지난 번호를 넘길 때까지 막힘
    last = commits("behind_v1")[0][0]
    job = submit("behind_v1", settings("v1", path), create=False)
    wait("behind_v1 다시 시작", lambda: restarted(job) > 0)
    expect(outcome("behind_v1", job)[:2] == (2, "undecidable"), "다시 시작한 직후에는 판정하지 않음")
    wait("behind_v1 checkpoint", lambda: restarted(job) > taken + 14)
    code, result = diagnose("behind_v1", job)
    expect((code, result["cause"], result["sink"]) == (1, "checkpoint_behind_table", "FlinkSink"), result)
    expect(commits("behind_v1")[0][0] == last and restarted(job) < last, "아직 막혀 있어야 함")
    cancel(job)

    # IcebergSink: job id가 같고 번호가 작으면 버림. 끝난 job id는 다시 받지 않아 클러스터를 새로 띄움
    subprocess.run(["docker", "compose", "restart", "jobmanager", "taskmanager"], cwd=HERE, check=True)
    wait("클러스터 다시 시작", cluster_up)
    last = commits("reused_v2")[0][0]
    rows = sum(ids("reused_v2").values())
    job = submit("reused_v2", settings("v2") + fixed, create=False)
    expect(job == FIXED_JOB, job)
    wait("reused_v2 다시 시작", lambda: restarted(job) > 0)
    produce(201, 210, STALL_TOPIC)
    wait("reused_v2 checkpoint", lambda: restarted(job) > 14)
    code, result = diagnose("reused_v2", job)
    expect((code, result["cause"], result["sink"]) == (1, "checkpoint_behind_table", "IcebergSink"), result)
    expect(restarted(job) < last and sum(ids("reused_v2").values()) == rows, "아직 막혀 있어야 함")
    wait("reused_v2 번호 넘김", lambda: restarted(job) > last + 3, 180)
    produce(211, 220, STALL_TOPIC)
    wait("reused_v2 다시 커밋", lambda: all(ids("reused_v2")[i] for i in range(211, 221)))
    found = ids("reused_v2")
    expect(not any(found[i] for i in range(201, 211)), "막힌 동안의 행은 버려짐")
    expect(outcome("reused_v2", job) == (0, "committing", None), "번호를 넘긴 뒤")
    cancel(job)
    print("커밋 없음 진단: 조용한 정상, 가릴 수 없음, 다섯 가지 막힘이 갈림")


def replay():
    """같은 Kafka 구간을 예전 코드와 바꾼 코드로 흘려 표를 비교함. 갱신이 있는 표(equality delete)를 씀."""
    total = "SELECT customer, SUM({}) AS amount, COUNT(*) AS n FROM orders GROUP BY customer;"
    queries = {
        "old": total.format("amount"),
        "same": total.format("amount * 1.00"),
        "broken": total.format("CAST(amount AS INT)"),
    }
    # 두 실행이 같은 구간을 읽게 끝을 고정함
    bounded = (
        ", 'scan.bounded.mode'='specific-offsets', 'scan.bounded.specific-offsets'='partition:0,offset:220'"
    )

    def run(name):
        create = (
            f"CREATE TABLE lake.shop.total_{name} (customer BIGINT, amount DECIMAL(38, 2), n BIGINT, "
            "PRIMARY KEY (customer) NOT ENFORCED) "
            "WITH ('format-version'='2', 'write.upsert.enabled'='true');\n"
        )
        select = (
            queries[name]
            .replace("SELECT customer, ", "SELECT customer, CAST(", 1)
            .replace(" AS amount", " AS DECIMAL(38, 2)) AS amount", 1)
        )
        job = sql(f"total_{name}", create + f"INSERT INTO lake.shop.total_{name} {select}", bounded=bounded)
        wait(f"total_{name}", lambda: flink(f"/jobs/{job}")["state"] == "FINISHED")

    list(ThreadPoolExecutor(3).map(run, queries))
    left = ["compare", "--left", "iceberg:lake.shop.total_old", "--key", "customer", "--right"]
    code, result = check(*left, "iceberg:lake.shop.total_same")
    expect((code, result["left"]["rows"]) == (0, 10), result)
    code, result = check(*left, "iceberg:lake.shop.total_broken")
    expect(code == 1 and list(result["changed_columns"]) == ["amount"], result)
    print("같은 구간 비교: 같은 계산은 통과, 바뀐 계산은 amount에서 실패")


RIDES = 40
# 같은 창, 같은 합을 두 번 배달에도 지키는 쪽과 지키지 못하는 쪽
AGGREGATE = (
    "INSERT INTO lake.shop.{table} SELECT zone, window_start, COUNT(*), CAST(SUM(fare) AS DECIMAL(38, 2)) "
    "FROM TABLE(TUMBLE(TABLE {source}, DESCRIPTOR(event_time), INTERVAL '1' HOUR)) "
    "GROUP BY zone, window_start, window_end;\n"
)


def rides_setup(table, copies):
    """`rides`라는 뷰로 같은 구간을 한 번이나 두 번 흘림. 처리 코드는 뷰만 읽음."""
    twice = " UNION ALL SELECT * FROM rides_raw" if copies == 2 else ""
    return (
        "CREATE TEMPORARY TABLE rides_raw (ride_id BIGINT, zone STRING, fare DECIMAL(10, 2), "
        "event_time TIMESTAMP(3), proc AS PROCTIME(), "
        "WATERMARK FOR event_time AS event_time - INTERVAL '5' SECOND) WITH ("
        "'connector'='kafka', 'topic'='rides', 'properties.bootstrap.servers'='kafka:9092', "
        f"'properties.group.id'='{table}', 'format'='json', "
        "'scan.startup.mode'='specific-offsets', "
        "'scan.startup.specific-offsets'='partition:0,offset:0', "
        "'scan.bounded.mode'='specific-offsets', "
        f"'scan.bounded.specific-offsets'='partition:0,offset:{RIDES}');\n"
        f"CREATE TEMPORARY VIEW rides AS SELECT * FROM rides_raw{twice};\n"
    )


def rides_job(kind, run):
    table = f"{kind}_{run}"
    text = rides_setup(table, 2 if run == "twice" else 1)
    if kind == "control":
        text += (
            f"CREATE TABLE lake.shop.{table} (ride_id BIGINT, zone STRING, fare DECIMAL(10, 2));\n"
            f"INSERT INTO lake.shop.{table} SELECT ride_id, zone, fare FROM rides;\n"
        )
    else:
        text += (
            f"CREATE TABLE lake.shop.{table} (zone STRING, window_start TIMESTAMP(3), rides BIGINT, "
            "fare DECIMAL(38, 2), PRIMARY KEY (zone, window_start) NOT ENFORCED) "
            "WITH ('format-version'='2', 'write.upsert.enabled'='true');\n"
        )
        source = "rides"
        if kind == "dedup":
            source = "first_rides"
            text += (
                "CREATE TEMPORARY VIEW first_rides AS SELECT ride_id, zone, fare, event_time FROM ("
                "SELECT *, ROW_NUMBER() OVER (PARTITION BY ride_id ORDER BY proc ASC) AS rn FROM rides) "
                "WHERE rn = 1;\n"
            )
        text += AGGREGATE.format(table=table, source=source)
    job = sql(table, text)
    wait(table, lambda: flink(f"/jobs/{job}")["state"] == "FINISHED", 180)


def totals(table):
    """창 수, 집계에 든 운행 수."""
    connection = duckdb.connect()
    try:
        source = open_source(connection, f"iceberg:lake.shop.{table}", "t")
        return connection.execute(f"SELECT COUNT(*), SUM(rides) FROM {source.relation}").fetchone()
    finally:
        connection.close()


def redelivery(admin):
    """같은 구간을 한 번과 두 번 흘려 결과가 같은지 `compare`로 확인함."""
    admin.create_topics([NewTopic("rides", 1, 1)])["rides"].result(30)
    producer = Producer({"bootstrap.servers": KAFKA})
    for i in range(RIDES):
        value = {
            "ride_id": i,
            "zone": ("north", "center", "south")[i % 3],
            "fare": (i * 137 % 1000 + 100) / 100,
            # 시각 순서로 넣고 1시간 창 3개에 걸침
            "event_time": f"2026-01-01 {i * 3 // RIDES:02d}:{i:02d}:00",
        }
        producer.produce("rides", json.dumps(value).encode(), partition=0)
    if producer.flush(30):
        raise SystemExit("Kafka에 다 쓰지 못함")
    plans = [("control", "once"), ("control", "twice")]
    plans += [(kind, run) for kind in ("naive", "dedup") for run in ("once", "again", "twice")]
    # 서로 기다리지 않는 작업이라 함께 돌림. 다른 시나리오의 작업과 slot을 나눠 씀
    with ThreadPoolExecutor(3) as pool:
        list(pool.map(lambda plan: rides_job(*plan), plans))

    def compare(left, right, *keys):
        options = [option for key in keys for option in ("--key", key)]
        return check(
            "compare",
            "--left",
            f"iceberg:lake.shop.{left}",
            "--right",
            f"iceberg:lake.shop.{right}",
            *options,
        )

    code, result = compare("control_once", "control_twice", "ride_id")
    found = result["differences"]
    expect((code, found["duplicated"], found["missing"], found["extra"]) == (1, RIDES, 0, 0), result)
    window = ("zone", "window_start")
    for kind, differs in (("naive", 1), ("dedup", 0)):
        code, result = compare(f"{kind}_once", f"{kind}_again", *window)
        expect((code, result["left"]["rows"]) == (0, 9), result)
        code, result = compare(f"{kind}_once", f"{kind}_twice", *window)
        expect(code == differs, result)
    code, result = compare("naive_once", "dedup_once", *window)
    expect(code == 0, result)
    # 마지막 창까지 나왔고, 중복 제거가 없는 쪽만 두 배가 됨
    expect(totals("naive_once") == (9, RIDES), totals("naive_once"))
    expect(totals("naive_twice") == (9, 2 * RIDES), totals("naive_twice"))
    expect(totals("dedup_twice") == (9, RIDES), totals("dedup_twice"))
    print("두 번 배달: 중복 제거가 없는 집계만 달라짐")


if __name__ == "__main__":
    main()
