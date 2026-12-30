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


def _cell(value: str) -> str:
    return "`" + value.replace("`", "'").replace("|", "\\|").replace("\n", " ") + "`"
