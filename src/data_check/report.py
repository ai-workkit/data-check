"""결과를 사람이 읽을 Markdown으로 바꿈."""

from __future__ import annotations

import json
from typing import Any

_VERDICTS = {
    "pass": "통과",
    "fail": "실패",
    "undecidable": "판정 불가",
    "safe": "그대로 되돌려도 됨",
    "rollback_first": "표부터 되돌려야 함",
    "unsafe": "되돌리면 안 됨",
    "committing": "커밋 중",
    "idle": "입력이 없어 조용함",
    "stalled": "커밋이 막힘",
}
_CAUSES = {
    "checkpoint_behind_table": "작업의 checkpoint 번호가 표에 적힌 번호보다 뒤",
    "commit_failing": "커미터가 실패를 되풀이함",
    "restart_loop": "작업이 실패와 재시작을 되풀이함",
    "checkpoint_disabled": "checkpoint를 켜지 않음",
    "checkpoint_not_completing": "checkpoint가 끝나지 않음",
}
_KINDS = {
    "missing": "오른쪽에 없는 키",
    "extra": "오른쪽에만 있는 키",
    "duplicated": "행 수가 다른 키",
    "changed": "값이 다른 키",
    "ambiguous": "짝을 지을 수 없는 키",
    "pending": "아직 도착하지 않았을 수 있는 키",
}


def to_markdown(result: dict[str, Any]) -> str:
    lines = [f"## data-check: {_VERDICTS[result['verdict']]}", ""]
    if result["schema"] == "data-check.compare/v1":
        lines += _compare(result)
    elif result["schema"] == "data-check.rewind/v1":
        lines += _rewind(result)
    elif result["schema"] == "data-check.stall/v1":
        lines += _stall(result)
    else:
        lines += [f"- {reason}" for reason in result["reasons"]]
    return "\n".join(lines).rstrip() + "\n"


def _compare(result: dict[str, Any]) -> list[str]:
    lines = ["| | 표 | 스냅샷 | 행 수 |", "|---|---|---|---|"]
    for side, label in (("left", "왼쪽"), ("right", "오른쪽")):
        source = result[side]
        snapshot = source["snapshot_id"] or "해당 없음"
        lines.append(f"| {label} | {_cell(source['source'])} | {snapshot} | {source['rows']} |")
    lines += ["", "| 차이 | 건수 |", "|---|---|"]
    lines += [f"| {_KINDS[kind]} | {count} |" for kind, count in result["differences"].items()]
    if result["changed_columns"]:
        lines += ["", "| 값이 다른 열 | 키 수 |", "|---|---|"]
        lines += [f"| {_cell(column)} | {count} |" for column, count in result["changed_columns"].items()]
    if result["reasons"]:
        lines += ["", *(f"- {reason}" for reason in result["reasons"])]
    for kind, rows in result["samples"].items():
        lines += ["", f"{_KINDS[kind]} 예시", "", "```json"]
        lines += [json.dumps(row, ensure_ascii=False) for row in rows]
        lines.append("```")
    return lines


def _rewind(result: dict[str, Any]) -> list[str]:
    lines = [
        f"- 표: {_cell(result['table'])} ({_cell(result['branch'])})",
        f"- savepoint 번호 {result['savepoint_checkpoint_id']},"
        f" 표에 적힌 마지막 번호 {result['latest_committed_checkpoint_id']}",
        f"- savepoint 뒤의 커밋 {result['commits_after_savepoint']}개,"
        f" 더해진 행 {result['records_added_after_savepoint']}개",
    ]
    for title, key in (
        ("막는 것", "blockers"),
        ("가릴 수 없는 것", "doubts"),
        ("주의", "warnings"),
        ("확인하지 않은 것", "unchecked"),
    ):
        if result[key]:
            lines += ["", f"### {title}", "", *(f"- {item}" for item in result[key])]
    if result["plan"]:
        lines += ["", "### 순서", "", *(f"{n}. {step}" for n, step in enumerate(result["plan"], 1))]
    return lines


def _stall(result: dict[str, Any]) -> list[str]:
    lines = [f"- 표: {_cell(result['table'])} ({_cell(result['branch'])})"]
    if result["cause"]:
        lines.append(f"- 원인: {_CAUSES[result['cause']]}")
    if result["job_id"]:
        lines.append(
            f"- 작업: {_cell(result['job_id'])} {result['job_state'] or ''} sink {result['sink']}".rstrip()
        )
    lines.append(f"- 마지막으로 성공한 checkpoint {result['latest_checkpoint_id']}")
    if last := result["last_commit"]:
        lines.append(
            f"- 표의 마지막 커밋: 번호 {last['checkpoint_id']}, {last['time']}, 행 {last['added_records']}개"
        )
    else:
        lines.append("- 표에 Flink가 남긴 커밋이 없음")
    for title, key in (
        ("근거", "reasons"),
        ("가릴 수 없는 것", "doubts"),
        ("할 일", "actions"),
        ("확인하지 않은 것", "unchecked"),
    ):
        if result[key]:
            lines += ["", f"### {title}", "", *(f"- {item}" for item in result[key])]
    return lines


def _cell(value: str) -> str:
    return "`" + value.replace("`", "'").replace("|", "\\|").replace("\n", " ") + "`"
