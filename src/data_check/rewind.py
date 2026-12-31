"""Flink 작업을 과거 savepoint로 되돌려도 되는지 진단함. 표를 바꾸지 않음.

Iceberg의 Flink sink는 커밋마다 스냅샷 요약에 checkpoint 번호를 적음. 표에 savepoint보다 뒤 번호가 남은 채로
되돌리면 이미 든 데이터가 한 번 더 들어감. FlinkSink는 지난 번호를 넘길 때까지 커밋을 미루기까지 해서 한동안
표가 멈춘 것처럼 보임. e2e/run.py가 Iceberg 1.12.0에서 잰 결과이고 관련 이슈는 apache/iceberg#10892.
"""

from __future__ import annotations

from collections.abc import Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from itertools import pairwise
from typing import Any

from pyiceberg.table.metadata import TableMetadata
from pyiceberg.table.snapshots import Snapshot

from data_check.errors import Undecidable

OPERATOR_ID = "flink.operator-id"
CHECKPOINT_ID = "flink.max-committed-checkpoint-id"


@dataclass(frozen=True)
class _Commit:
    snapshot: Snapshot
    operation: str
    summary: dict[str, str]

    @property
    def checkpoint_id(self) -> int:
        return int(self.summary[CHECKPOINT_ID])


def history(metadata: TableMetadata, branch: str) -> list[_Commit]:
    """브랜치에 남아 있는 스냅샷을 새것부터 냄. 만료된 앞부분은 들어 있지 않음."""
    if branch not in metadata.refs:
        raise Undecidable(f"브랜치 {branch}이 없음. 아직 아무것도 쓰지 않은 표일 수 있음")
    by_id = {s.snapshot_id: s for s in metadata.snapshots}
    current: int | None = metadata.refs[branch].snapshot_id
    commits: list[_Commit] = []
    while current is not None and (snapshot := by_id.get(current)) is not None:
        if snapshot.summary is None:
            commits.append(_Commit(snapshot, "unknown", {}))
        else:
            properties = dict(snapshot.summary.additional_properties)
            commits.append(_Commit(snapshot, snapshot.summary.operation.value, properties))
        current = snapshot.parent_snapshot_id
    return commits


def diagnose(
    metadata: TableMetadata,
    table: str,
    checkpoint_id: int,
    *,
    branch: str = "main",
    operator_id: str | None = None,
    savepoint_time: datetime | None = None,
    independent_writers: bool = False,
    waiting: Mapping[int, bool] | None = None,
    unread: str | None = None,
    kafka_problems: Sequence[str] | None = None,
    carried: Collection[tuple[str, str, int]] = (),
    savepoint_jobs: Collection[str] = (),
) -> dict[str, Any]:
    """`verdict`: safe(그대로 되돌림), rollback_first(표부터 되돌림), unsafe(되돌리면 안 됨), undecidable.

    `waiting`은 savepoint가 품은 커밋 대기 manifest의 checkpoint 번호와 파일이 모두 남아 있는지. savepoint를
    읽지 못했으면 None. `unread`는 savepoint의 sink 상태에 찾지 못한 manifest가 있을 수 있으면 그 까닭.
    `carried`는 찾은 manifest마다의 (job id, operator id, checkpoint 번호).
    `savepoint_jobs`는 savepoint를 만든 작업의 job id(또는 그 앞부분)로 알려진 것.
    """
    commits = history(metadata, branch)
    written = [c for c in commits if CHECKPOINT_ID in c.summary]
    if not written:
        raise Undecidable("남아 있는 스냅샷에 Flink가 쓴 기록이 없음. 다른 도구로 쓴 표이거나 기록이 만료됨")
    operators = sorted({c.summary.get(OPERATOR_ID, "") for c in written})
    if operator_id is None:
        if len(operators) > 1:
            raise Undecidable(f"이 표에 쓰는 Flink 작업이 여럿임. operator id를 하나 골라야 함: {operators}")
        operator_id = operators[0]
    elif operator_id not in operators:
        raise Undecidable(f"operator id {operator_id}이 쓴 기록이 없음. 있는 것: {operators}")

    mine = [c for c in written if c.summary.get(OPERATOR_ID, "") == operator_id]
    numbers = [c.checkpoint_id for c in mine]
    if any(newer < older for newer, older in pairwise(numbers)):
        raise Undecidable(
            "checkpoint 번호가 중간에 줄어듦. 상태 없이 새로 시작했거나 이미 한 번 되감은 표라 "
            "번호만으로 되돌릴 지점을 고를 수 없음"
        )

    after = [c for c in mine if c.checkpoint_id > checkpoint_id]
    before = [c for c in mine if c.checkpoint_id <= checkpoint_id]
    doubts = _numbering_doubts(before, after, checkpoint_id, savepoint_time, carried)
    if before and before[0].checkpoint_id == checkpoint_id:
        # savepoint 번호의 manifest는 savepoint를 만든 작업이 쓴 것
        known = [*savepoint_jobs]
        known += [job for job, operator, n in carried if (operator, n) == (operator_id, checkpoint_id)]
        doubts += _writer_doubts(before[0], checkpoint_id, known)
    warnings: list[str] = []
    blockers = [f"Kafka: {problem}" for problem in kafka_problems or ()]
    # 작업을 멈추지 않고 만든 savepoint는 커밋을 일으키지 않음. FlinkSink는 그때 대기 중이던 데이터를 다음
    # checkpoint 번호로 커밋하면서 임시 manifest를 지우므로, 표까지 되돌리면 다시 시작한
    # 작업이 없는 파일을 찾다가 멈춤
    kept_id = before[0].checkpoint_id if before else 0
    if kept_id < checkpoint_id:
        needed = {number: there for number, there in (waiting or {}).items() if number > kept_id}
        if waiting is None:
            doubts.append(
                f"savepoint 번호 {checkpoint_id}로 쓴 커밋이 없는데 savepoint 파일을 받지 않아, 커밋을 "
                "기다리던 데이터가 있었는지 알 수 없음. --savepoint로 줌"
            )
        elif not all(needed.values()):
            blockers.append(
                "savepoint를 만들 때 커밋을 기다리던 데이터가 있었고 그 임시 파일이 이미 지워짐. 다시 시작한 "
                "작업이 그 파일을 찾다가 시작하지 못함. 작업을 멈추며 만든 savepoint나 다른 savepoint를 씀"
            )
        elif unread:
            doubts.append(
                f"savepoint 번호 {checkpoint_id}로 쓴 커밋이 없는데 savepoint의 sink 상태를 다 읽지 못해"
                f"({unread}) 커밋을 기다리던 데이터가 있었는지 알 수 없음. 작업을 멈추며 만든 savepoint나 "
                "다른 savepoint를 씀"
            )
        elif not needed:
            warnings.append(
                "savepoint 번호로 쓴 커밋이 없고 커밋을 기다리던 파일도 없어, 그때 새 데이터가 없었다고 봄"
            )
    if savepoint_time is None:
        warnings.append("savepoint 시각을 받지 않아 번호만으로 앞뒤를 가림")
    unchecked = ["이 표를 이어 읽는 뒤 단계(증분 조회, 스트리밍 읽기)가 있는지"]
    if kafka_problems is None:
        unchecked.append("savepoint의 Kafka 위치가 아직 보존돼 있는지")
    if len(operators) > 1:
        unchecked.append(f"같은 표에 쓰는 다른 Flink 작업: {[o for o in operators if o != operator_id]}")

    target: _Commit | None = None
    others: list[_Commit] = []
    if after:
        span = commits[: commits.index(after[-1]) + 1]
        rest = commits[len(span) :]
        target = rest[0] if rest else None
        if target is None:
            blockers.append("savepoint 시점의 스냅샷이 남아 있지 않음. 만료됐거나 그 뒤에 처음 쓴 표")
        others = [c for c in span if c not in after and c.operation != "replace"]
        if others:
            blockers.append(f"되돌리면 다른 작업이 쓴 커밋 {len(others)}개가 함께 사라짐")
        if any(c.operation == "replace" for c in span):
            warnings.append("되돌릴 구간의 파일 합치기 결과도 사라짐. 데이터는 그대로이고 다시 합치면 됨")
        if target is not None and target.snapshot.schema_id != span[0].snapshot.schema_id:
            warnings.append("그 사이 표의 열이 바뀜. 스냅샷을 되돌려도 열 정의는 지금 것으로 남음")
    # 새 배포에서 operator id가 바뀌었다면 되돌려도 남는 커밋이 같은 데이터를 이미 쓴 것일 수 있음
    first = commits.index(after[-1]) + 1 if after else 0
    kept = (
        [c for c in commits[first : commits.index(before[0])] if c.operation != "replace"] if before else []
    )
    if kept and not independent_writers:
        doubts.append(
            f"이 작업의 savepoint 앞 커밋보다 나중에 다른 작업이 쓴 커밋이 {len(kept)}개 남음. 같은 데이터를 "
            "쓴 것이면 되돌린 뒤 중복됨. 무관한 작업이 확실하면 --independent-writers를 줌"
        )

    verdict = "unsafe" if blockers else "undecidable" if doubts else "rollback_first" if after else "safe"
    return {
        "schema": "data-check.rewind/v1",
        "verdict": verdict,
        "table": table,
        "branch": branch,
        "operator_id": operator_id,
        "savepoint_checkpoint_id": checkpoint_id,
        "latest_committed_checkpoint_id": numbers[0],
        "kept_checkpoint_id": before[0].checkpoint_id if before else None,
        "commits_after_savepoint": len(after),
        "records_added_after_savepoint": sum(int(c.summary.get("added-records", 0)) for c in after),
        "current_snapshot_id": commits[0].snapshot.snapshot_id,
        "rollback_snapshot_id": target.snapshot.snapshot_id if target else None,
        "other_commits": [
            {"snapshot_id": c.snapshot.snapshot_id, "operation": c.operation} for c in [*others, *kept]
        ],
        "savepoint_time": savepoint_time.isoformat() if savepoint_time else None,
        "blockers": blockers,
        "doubts": doubts,
        "warnings": warnings,
        "unchecked": unchecked,
        "plan": _plan(table, branch, commits[0], target) if verdict == "rollback_first" and target else [],
    }


def _numbering_doubts(
    before: Sequence[_Commit],
    after: Sequence[_Commit],
    checkpoint_id: int,
    savepoint_time: datetime | None,
    carried: Collection[tuple[str, str, int]],
) -> list[str]:
    """번호로 가린 앞뒤를 믿을 수 없는 까닭. 상태 없이 새로 시작한 작업은 번호를 1부터 다시 셈."""
    if savepoint_time is None:
        if before and before[0].checkpoint_id == checkpoint_id:
            return []
        return [
            f"savepoint 번호 {checkpoint_id}로 커밋한 스냅샷이 없어 번호만으로는 앞뒤를 가릴 수 없음. "
            "savepoint를 만든 시각을 --savepoint-time으로 줌"
        ]
    # checkpoint가 끝난 뒤의 커밋이 끝나기 전에 savepoint가 시작되면 앞 번호가 늦게 들어감. savepoint가
    # 그 번호의 manifest를 커밋 대기로 품었으면 되감기 전부터 있던 데이터임. 시각 여유는 두지 않음
    late = [
        c
        for c in before
        if c.checkpoint_id < checkpoint_id
        and _committed(c) > savepoint_time
        and (c.summary.get("flink.job-id", ""), c.summary.get(OPERATOR_ID, ""), c.checkpoint_id)
        not in carried
    ]
    early = [c for c in after if _committed(c) < savepoint_time]
    if late or early:
        return [
            f"번호와 시각이 어긋나는 커밋이 {len(late) + len(early)}개 있음. "
            "작업을 상태 없이 새로 시작해 번호를 다시 센 표이거나 savepoint 시각을 잘못 적음"
        ]
    return []


def _writer_doubts(commit: _Commit, checkpoint_id: int, known: Sequence[str]) -> list[str]:
    """번호가 같아도 다른 작업의 커밋일 수 있음. 상태 없이 시작한 작업은 그 번호까지 다시 셈."""
    if not known:
        return [
            f"savepoint를 만든 작업의 job id를 몰라 checkpoint {checkpoint_id}의 커밋이 그 작업의 것인지 "
            "확인하지 못함. --job-id로 줌"
        ]
    writer = commit.summary.get("flink.job-id", "")
    if all(writer.startswith(job) for job in known):
        return []
    return [
        f"checkpoint {checkpoint_id}의 커밋을 쓴 작업({writer or '기록 없음'})이 savepoint를 만든 작업"
        f"({', '.join(sorted(set(known)))})과 다름"
    ]


def _committed(commit: _Commit) -> datetime:
    return datetime.fromtimestamp(commit.snapshot.timestamp_ms / 1000, UTC)


def _plan(table: str, branch: str, head: _Commit, target: _Commit) -> list[str]:
    catalog, _, name = table.partition(".")
    head_id, target_id = head.snapshot.snapshot_id, target.snapshot.snapshot_id
    tag = f"before_rewind_{head_id}"
    if branch == "main":
        move = f"CALL {catalog}.system.rollback_to_snapshot('{name}', {target_id})"
    else:
        move = f"ALTER TABLE {table} REPLACE BRANCH `{branch}` AS OF VERSION {target_id}"
    return [
        "Flink 작업을 멈추고 이 표에 쓰는 것이 없는지 확인",
        f"진단을 한 번 더 돌려 표의 현재 스냅샷이 그대로 {head_id}인지 확인. 다르면 새 결과를 따름",
        "Spark SQL로 지금 상태에 이름표를 붙임: "
        f"ALTER TABLE {table} CREATE TAG `{tag}` AS OF VERSION {head_id}",
        f"Spark SQL로 표를 되돌림: {move}",
        "savepoint에서 Flink 작업을 다시 시작",
        "새 데이터가 커밋되는지 보고, 이름표와 비교: "
        f"data-check compare --left iceberg:{table}@{tag} --right iceberg:{table} --key 키열",
    ]
