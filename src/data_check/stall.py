"""작업은 도는데 표에 새 커밋이 없는 까닭을 진단함. 표, Kafka, Flink를 바꾸지 않음.

판정의 바탕은 Iceberg 1.12.0의 두 sink가 새 데이터가 없어도 checkpoint N개마다 빈 커밋을 남긴다는 것임
(N은 표 속성 `flink.max-continuous-empty-commits`, 기본 10). checkpoint가 N개 넘게 끝났는데 커밋이 하나도
없으면 입력이 없어서가 아니라 커미터가 커밋하지 않는 것임. e2e/run.py가 두 sink에서 잼.
"""

from __future__ import annotations

import re
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any

from pyiceberg.table.metadata import TableMetadata

from data_check.errors import Undecidable
from data_check.flink import Job
from data_check.rewind import CHECKPOINT_ID, OPERATOR_ID, _Commit, history

JOB_ID = "flink.job-id"
EMPTY_COMMITS = "flink.max-continuous-empty-commits"
# 끝난 checkpoint의 커밋이 진행 중이거나 REST의 통계가 늦을 수 있어 두는 여유
_SLACK = 2
# 작업 시작 시각(JobManager)과 커밋 시각(커밋한 쪽)의 시계 차이
_CLOCK_MS = 5_000
_COMMITTER = re.compile(r"org\.apache\.iceberg\.flink\.sink\.(?:IcebergFilesCommitter|IcebergCommitter)\b")
_CAUSED_BY = re.compile(r"^Caused by: ([\w.$]+)", re.M)

# (이 시각 뒤, 이 시각 앞)에 들어온 입력이 있는 파티션
FindInput = Callable[[int, int], list[str]]


@dataclass
class _Finding:
    verdict: str = "undecidable"
    cause: str | None = None
    input: str = "unchecked"
    reasons: list[str] = field(default_factory=list)
    doubts: list[str] = field(default_factory=list)
    actions: list[str] = field(default_factory=list)


def _has_data(commit: _Commit) -> bool:
    keys = ("added-data-files", "added-delete-files", "deleted-data-files")
    return any(int(commit.summary.get(key, 0)) for key in keys)


def _iso(milliseconds: int) -> str:
    return datetime.fromtimestamp(milliseconds / 1000, UTC).isoformat(timespec="seconds")


def _describe(commit: _Commit | None) -> dict[str, Any] | None:
    if commit is None:
        return None
    return {
        "snapshot_id": commit.snapshot.snapshot_id,
        "checkpoint_id": commit.checkpoint_id,
        "job_id": commit.summary.get(JOB_ID),
        "time": _iso(commit.snapshot.timestamp_ms),
        "added_records": int(commit.summary.get("added-records", 0)),
    }


def _sink(operators: str) -> str:
    if "IcebergFilesCommitter" in operators:
        return "FlinkSink"
    if "Committer" in operators:
        return "IcebergSink"
    return "unknown"


def _writes(operators: str, table: str) -> bool:
    """작업 그래프에 표 이름이 있는지. Flink의 카탈로그 이름은 다를 수 있어 네임스페이스.표로 찾음."""
    name = re.escape(table.partition(".")[2])
    return re.search(rf"(?<![\w-]){name}(?![\w-])", operators) is not None


def diagnose(
    metadata: TableMetadata,
    table: str,
    *,
    job: Job | None = None,
    checkpoint_id: int | None = None,
    restored_id: int | None = None,
    job_id: str | None = None,
    branch: str = "main",
    operator_id: str | None = None,
    writes_table: bool = False,
    find_input: FindInput | None = None,
) -> dict[str, Any]:
    """`verdict`: committing(커밋 중), idle(입력이 없어 조용함), stalled(막힘), undecidable.

    `job`은 REST에서 읽은 것. 없으면 `checkpoint_id`(마지막으로 성공한 checkpoint)만으로 좁게 봄.
    `restored_id`는 그때 작업을 이어받은 checkpoint 번호이고 상태 없이 시작했으면 0, 모르면 None.
    """
    # 첫 커밋부터 실패하는 작업도 진단해야 하므로 스냅샷이 없는 표는 빈 기록으로 둠
    empty = branch == "main" and branch not in metadata.refs and not metadata.snapshots
    commits = [] if empty else history(metadata, branch)
    written = [c for c in commits if CHECKPOINT_ID in c.summary]
    if job is not None:
        job_id, latest, restored_id = job.job_id, job.latest_id, job.restored_id or 0
        latest = max(latest or 0, restored_id)
        failed = job.failed
    elif checkpoint_id is not None:
        latest, failed = checkpoint_id, 0
    else:
        raise Undecidable("Flink 작업 정보나 checkpoint 번호가 있어야 함")

    ours = [c for c in written if c.summary.get(JOB_ID) == job_id]
    operators = sorted({c.summary.get(OPERATOR_ID, "") for c in ours or written})
    if operator_id is None:
        if len(operators) > 1:
            raise Undecidable(f"이 표에 쓰는 Flink 작업이 여럿임. operator id를 하나 골라야 함: {operators}")
        operator_id = operators[0] if operators else None
    elif operator_id not in {c.summary.get(OPERATOR_ID, "") for c in written}:
        raise Undecidable(f"operator id {operator_id}이 쓴 기록이 없음")
    same = [c for c in written if c.summary.get(OPERATOR_ID, "") == operator_id]
    newest = same[0] if same else None
    # 이번 실행이 남긴 커밋. job id를 고정한 배포는 지난 실행의 커밋과 job id가 같아 시각으로 가름
    since = job.started_ms - _CLOCK_MS if job else 0
    own = next(
        (
            c
            for c in same
            if (job_id is None or c.summary.get(JOB_ID) == job_id)
            and c.checkpoint_id <= latest
            and c.snapshot.timestamp_ms >= since
            # 번호만 받았으면 시각으로 가를 수 없어, 이어받은 번호 앞의 커밋은 지난 실행의 것으로 봄
            and (job is not None or (c is newest and (restored_id is None or c.checkpoint_id > restored_id)))
        ),
        None,
    )
    every = int(metadata.properties.get(EMPTY_COMMITS, 10))
    sink = _sink(job.operators) if job else "unknown"
    found = _Finding()
    on_branch = {c.snapshot.snapshot_id for c in commits}
    elsewhere = own is None and any(
        s.snapshot_id not in on_branch
        and s.summary is not None
        and job_id is not None
        and s.summary.additional_properties.get(JOB_ID) == job_id
        and s.timestamp_ms >= since
        for s in metadata.snapshots
    )
    if elsewhere:
        found.doubts.append(f"이 작업이 브랜치 {branch}이 아닌 곳에 커밋함. --branch를 확인")
    else:
        _judge(found, job, every, latest, restored_id, failed, own, newest, same, sink, find_input)
    if found.verdict == "stalled" and job and not (writes_table or _writes(job.operators, table)):
        found.verdict, found.cause, found.actions = "undecidable", None, []
        found.doubts.append(
            "작업 그래프에서 이 표의 이름을 찾지 못해 이 작업이 이 표에 쓰는지 모름. "
            "FlinkSink나 IcebergSink로 이 표에 쓰는 것이 확실하면 --writes-table을 줌"
        )
    unchecked = ["DynamicIcebergSink는 대상이 아님. 빈 커밋을 남기는 방식을 재지 않음"]
    if job is None:
        unchecked += [
            "작업이 RUNNING인지, checkpoint가 지금도 성공하는지, 커미터 예외가 있는지(--flink-url이 필요)",
            "이 작업이 이 표에 쓰는지",
        ]
    if found.input == "unchecked":
        unchecked.append("Kafka에 새 입력이 있는지")
    base = max(own.checkpoint_id if own else 0, restored_id or 0)
    return {
        "schema": "data-check.stall/v1",
        "verdict": found.verdict,
        "cause": found.cause,
        "table": table,
        "branch": branch,
        "job_id": job_id,
        "job_state": job.state if job else None,
        "sink": sink,
        "operator_id": operator_id,
        "latest_checkpoint_id": latest,
        "restored_checkpoint_id": restored_id,
        "checkpoints_without_commit": latest - base if own or restored_id is not None else None,
        "empty_commit_every": every,
        "last_commit": _describe(newest),
        "last_data_commit": _describe(next((c for c in same if _has_data(c)), None)),
        "input": found.input,
        "reasons": found.reasons,
        "doubts": found.doubts,
        "actions": found.actions,
        "unchecked": unchecked,
    }


def _judge(
    found: _Finding,
    job: Job | None,
    every: int,
    latest: int,
    restored_id: int | None,
    failed: int,
    own: _Commit | None,
    newest: _Commit | None,
    same: list[_Commit],
    sink: str,
    find_input: FindInput | None,
) -> None:
    if job is not None and _job_broken(found, job, newest):
        return
    limit = every + _SLACK
    margin = (job.interval_ms or 0) + _CLOCK_MS if job else 60_000
    data = next((c for c in same if _has_data(c)), None)
    after = data.snapshot.timestamp_ms + margin if data else 0

    if own is None and restored_id is None:
        found.doubts.append(
            "이번 실행이 남긴 커밋을 찾지 못함. 작업을 이어받은 번호를 --restored-checkpoint-id로 줌"
            "(상태 없이 시작했으면 0)"
        )
        return
    gap = latest - max(own.checkpoint_id if own else 0, restored_id or 0)

    # 마지막으로 성공한 checkpoint 앞에 들어온 입력은 표에 있거나 걸러졌어야 함
    checked_until = (job.latest_ms if job and job.latest_ms else _now()) - margin
    # 다시 시작하면 이어받은 번호가 새로워지므로, 살아 있는지는 남긴 커밋부터 셈
    if own is not None and latest - own.checkpoint_id <= limit:
        if _has_data(own):
            _judge_data_commit(found, own, latest, margin, checked_until, find_input)
            return
        found.reasons.append(
            f"checkpoint {own.checkpoint_id}에서 빈 커밋을 남김. 커미터는 살아 있고 새 파일이 없음"
        )
        if find_input is None:
            found.doubts.append("입력이 없는 것인지 sink까지 오지 않는 것인지 Kafka를 봐야 함")
            return
        if checked_until <= after:
            found.doubts.append("마지막 데이터 커밋과 너무 가까워 입력을 가를 수 없음. 잠시 뒤 다시 돌림")
            return
        if partitions := find_input(after, checked_until):
            _input_not_committed(found, partitions)
            return
        found.input, found.verdict = "none", "idle"
        found.reasons.append("마지막 데이터 커밋부터 마지막 checkpoint 직전까지 들어온 입력이 없음")
        return

    if find_input is not None:
        partitions = find_input(after, job.now_ms if job else _now())
        found.input = "new" if partitions else "none"
    if gap <= limit:
        found.doubts.append(
            f"작업을 이어받은 뒤 끝난 checkpoint가 {gap}개라 아직 커밋이 없어도 이상하지 않음. "
            f"{limit}개를 넘긴 뒤 다시 돌림"
        )
        if newest and newest.checkpoint_id > latest:
            found.doubts.append(
                f"표에 적힌 번호 {newest.checkpoint_id}가 작업의 번호 {latest}보다 앞섬. 그때도 커밋이 "
                "없으면 이것이 까닭일 수 있음"
            )
        return
    if gap - failed <= limit:
        found.doubts.append(
            f"커밋 없이 번호가 {gap}만큼 늘었지만 실패한 checkpoint {failed}개가 섞여 있어 가를 수 없음"
        )
        return
    found.reasons.append(
        f"checkpoint 번호가 {gap}만큼 늘도록 커밋이 없음. 정상이면 새 데이터가 없어도 {every}개마다 남음"
    )
    if own is not None or newest is None or newest.checkpoint_id <= latest:
        found.doubts.append(
            "커미터가 커밋하지 않는 듯하지만 까닭을 가르지 못함. TaskManager 로그의 커미터 기록과 "
            "sink의 operator id(uid)가 바뀌지 않았는지 확인"
        )
        return
    found.verdict, found.cause = "stalled", "checkpoint_behind_table"
    found.reasons.append(
        f"표의 {OPERATOR_ID} {newest.summary.get(OPERATOR_ID)}에 적힌 번호 {newest.checkpoint_id}가 "
        f"작업의 번호 {latest}보다 앞서 커미터가 이미 커밋한 것으로 봄"
    )
    wait = newest.checkpoint_id - latest + 1
    if job and job.interval_ms:
        wait_text = f"checkpoint {wait}개(약 {wait * job.interval_ms // 1000}초)"
    else:
        wait_text = f"checkpoint {wait}개"
    deferred = (
        f"FlinkSink: 커밋을 미룰 뿐이라 {wait_text} 뒤에 쌓인 것을 함께 커밋함. 옛 savepoint에서 되감은 "
        "것이면 그때 이미 든 데이터가 한 번 더 들어감. 기다리기 전에 작업을 멈추고 rewind로 진단"
    )
    dropped = (
        f"IcebergSink: {wait_text} 동안의 데이터를 커밋하지 않고 버림. 기다리면 표에서 빠지므로 작업을 "
        "멈추고, 빠진 구간의 Kafka 위치부터 다시 처리함. 상태 없이 새로 시작한 것이면 job id나 "
        "uidSuffix를 바꿔야 다시 버리지 않음"
    )
    found.actions += {"FlinkSink": [deferred], "IcebergSink": [dropped]}.get(sink, [deferred, dropped])


def _input_not_committed(found: _Finding, partitions: list[str]) -> None:
    found.input, found.verdict = "new", "undecidable"
    found.doubts.append(
        f"마지막 데이터 커밋 뒤에 들어온 입력이 있는데 새 데이터 커밋이 없음: {partitions}. "
        "조건에 걸려 모두 버려졌는지, watermark가 멈춰 window가 닫히지 않는지, "
        "source가 읽지 않는지는 이 도구로 가리지 못함"
    )


def _judge_data_commit(
    found: _Finding,
    own: _Commit,
    latest: int,
    margin: int,
    checked_until: int,
    find_input: FindInput | None,
) -> None:
    """이번 실행의 마지막 커밋에 데이터가 있음. 그 뒤 checkpoint가 여럿 지났으면 입력도 봄."""
    later = latest - own.checkpoint_id
    reason = f"checkpoint {own.checkpoint_id}에서 데이터를 커밋함"
    after = own.snapshot.timestamp_ms + margin
    if find_input is None:
        reason += f". 그 뒤 checkpoint {later}개 동안 들어온 입력은 확인하지 않음"
    elif later > 1 and checked_until > after:
        if partitions := find_input(after, checked_until):
            found.reasons.append(reason)
            _input_not_committed(found, partitions)
            return
        found.input = "none"
        reason += ". 그 뒤 마지막 checkpoint 직전까지 들어온 입력이 없음"
    found.verdict = "committing"
    found.reasons.append(reason)


def _cause_of(error: tuple[int, str, str]) -> str:
    """예외의 종류만 냄. 글에는 데이터나 접속 정보가 섞일 수 있음."""
    causes = _CAUSED_BY.findall(error[2])
    return causes[-1] if causes else error[1]


def _not_progressing(found: _Finding, job: Job, interval_ms: int) -> bool:
    """마지막 성공 checkpoint 뒤의 일. 판정을 마쳤으면 참.

    다시 시작하면 이어받은 번호와 시각이 새로워지므로, 성공한 checkpoint만 진행으로 셈.
    """
    succeeded = job.latest_ms or job.started_ms
    errors = [e for e in job.errors if e[0] > succeeded]
    restored = job.restored_ms if job.restored_ms and job.restored_ms > succeeded else None
    age = job.now_ms - succeeded
    pause = job.min_pause_ms or 0
    # 정상이어도 다음 checkpoint는 간격이나 pause만큼 기다렸다 시작해 timeout까지 걸릴 수 있음
    if job.min_pause_ms is None:
        limit = max(3 * interval_ms, job.timeout_ms)
    else:
        limit = max(3 * interval_ms, max(interval_ms, pause) + job.timeout_ms)
    since = f"마지막으로 성공한 checkpoint({_iso(job.latest_ms)})" if job.latest_ms else "작업을 시작한"
    if len(errors) >= 2 and age > 2 * max(interval_ms, pause):
        last = max(errors)
        found.verdict, found.cause = "stalled", "restart_loop"
        found.reasons.append(
            f"{since} 뒤 예외가 {len(errors)}번 남. 마지막은 {_iso(last[0])} {_cause_of(last)}. "
            "성공한 checkpoint가 없으면 커밋도 없음"
        )
        found.actions.append(
            "JobManager의 예외 기록에서 까닭(깨진 입력, checkpoint timeout, 메모리 등)을 고침"
        )
        return True
    # 실패나 재시작이 방금이면 아직 모름. 한도를 넘긴 지 오래고 그 뒤 조용하면 끝난 checkpoint가 없는 것
    events = [e[0] for e in errors] + ([restored] if restored else [])
    if events and (age <= limit or job.now_ms - max(events) <= limit):
        if errors or job.latest_ms or age > limit:
            found.doubts.append(
                f"{since} 뒤 작업이 실패했거나 다시 시작함. 되풀이되는지 아직 모르므로 "
                "checkpoint가 성공할 때쯤 다시 돌림"
            )
            return True
    if age > limit:
        found.verdict, found.cause = "stalled", "checkpoint_not_completing"
        found.reasons.append(
            f"{age // 1000}초 동안 끝난 checkpoint가 없음(실패 {job.failed}개). "
            "Iceberg sink는 checkpoint가 끝날 때만 커밋함"
        )
        found.actions.append("Flink의 checkpoint 실패 까닭(backpressure, 저장소, timeout)을 확인")
        return True
    return False


def _job_broken(found: _Finding, job: Job, newest: _Commit | None) -> bool:
    """커밋 번호를 보기 전에 가려지는 것. 판정을 마쳤으면 참."""
    if job.state not in ("RUNNING", "RESTARTING", "FAILING"):
        found.doubts.append(f"작업이 {job.state} 상태임. 도는 작업만 진단함")
        return True
    if job.interval_ms is None:
        found.verdict, found.cause = "stalled", "checkpoint_disabled"
        found.reasons.append("checkpoint를 켜지 않음. Iceberg sink는 checkpoint가 끝날 때만 커밋함")
        found.actions.append("execution.checkpointing.interval을 주고 다시 시작")
        return True
    after = newest.snapshot.timestamp_ms if newest else 0
    errors = [e for e in job.errors if e[0] > after and _COMMITTER.search(e[2])]
    # 한 번 실패하고 다시 시작해 도는 작업은 다음 커밋까지 기다려 봐야 함
    if len(errors) >= 2 or (errors and job.state != "RUNNING"):
        last = max(errors)
        found.verdict, found.cause = "stalled", "commit_failing"
        found.reasons.append(
            f"마지막 커밋 뒤 커미터에서 예외가 {len(errors)}번 남. 마지막은 {_iso(last[0])} {_cause_of(last)}"
        )
        found.actions.append("JobManager의 예외 기록에서 자세한 글을 보고 카탈로그, 저장소, 표 설정을 확인")
        return True
    if _not_progressing(found, job, job.interval_ms):
        return True
    if job.state != "RUNNING":
        found.doubts.append(f"작업이 {job.state} 상태임. 잠시 뒤 다시 돌림")
        return True
    return False


def _now() -> int:
    return int(datetime.now(UTC).timestamp() * 1000)
