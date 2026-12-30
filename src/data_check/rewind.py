"""Flink 작업을 과거 savepoint로 되돌려도 되는지 진단함. 표를 바꾸지 않음.

Iceberg의 Flink sink는 커밋마다 스냅샷 요약에 checkpoint 번호를 적음. 표에 savepoint보다 뒤 번호가 남은 채로
되돌리면 이미 든 데이터가 한 번 더 들어감. FlinkSink는 지난 번호를 넘길 때까지 커밋을 미루기까지 해서 한동안
표가 멈춘 것처럼 보임. e2e/run.py가 Iceberg 1.12.0에서 잰 결과이고 관련 이슈는 apache/iceberg#10892.
"""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass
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
    kafka_problems: Sequence[str] | None = None,
) -> dict[str, Any]:
    """`verdict`: safe(그대로 되돌림), rollback_first(표부터 되돌림), unsafe(되돌릴 수 없음)."""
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
    warnings: list[str] = []
    blockers = [f"Kafka: {problem}" for problem in kafka_problems or ()]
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
    before = [c for c in mine if c.checkpoint_id <= checkpoint_id]
    if before and before[0].checkpoint_id < checkpoint_id:
        warnings.append(
            f"savepoint 번호 {checkpoint_id}로 커밋한 스냅샷이 없고 그 앞은 {before[0].checkpoint_id}번. "
            "그 사이 데이터가 없었거나 뒤 커밋에 합쳐졌을 수 있음"
        )

    verdict = "unsafe" if blockers else "rollback_first" if after else "safe"
    return {
        "schema": "data-check.rewind/v1",
        "verdict": verdict,
        "table": table,
        "branch": branch,
        "operator_id": operator_id,
        "savepoint_checkpoint_id": checkpoint_id,
        "latest_committed_checkpoint_id": numbers[0],
        "commits_after_savepoint": len(after),
        "records_added_after_savepoint": sum(int(c.summary.get("added-records", 0)) for c in after),
        "current_snapshot_id": commits[0].snapshot.snapshot_id,
        "rollback_snapshot_id": target.snapshot.snapshot_id if target else None,
        "other_commits": [{"snapshot_id": c.snapshot.snapshot_id, "operation": c.operation} for c in others],
        "blockers": blockers,
        "warnings": warnings,
        "unchecked": unchecked,
        "plan": _plan(table, branch, commits[0], target) if verdict == "rollback_first" and target else [],
    }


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
        "Spark SQL로 지금 상태에 이름표를 붙임: "
        f"ALTER TABLE {table} CREATE TAG `{tag}` AS OF VERSION {head_id}",
        f"Spark SQL로 표를 되돌림: {move}",
        "savepoint에서 Flink 작업을 다시 시작",
        "새 데이터가 커밋되는지 보고, 이름표와 비교: "
        f"data-check compare --left iceberg:{table}@{tag} --right iceberg:{table} --key 키열",
    ]
