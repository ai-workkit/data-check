"""두 표를 키로 맞춰 행마다 비교함."""

from __future__ import annotations

import re
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import duckdb

from data_check.errors import Undecidable
from data_check.sources import open_source, quote

_INTEGERS = {
    "TINYINT", "SMALLINT", "INTEGER", "BIGINT", "HUGEINT",
    "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT",
}  # fmt: skip
_FLOATS = {"FLOAT", "DOUBLE"}
_LOCAL_TIMES = {"TIMESTAMP", "TIMESTAMP_S", "TIMESTAMP_MS", "TIMESTAMP_NS"}
_TEXTS = {"VARCHAR", "UUID", "JSON"}
_DECIMAL = re.compile(r"DECIMAL\((\d+),(\d+)\)\Z")


@dataclass(frozen=True)
class Options:
    keys: Sequence[str]
    ignore: Sequence[str] = ()
    tolerance: Mapping[str, float] = field(default_factory=dict)
    where: str | None = None
    lag_column: str | None = None
    lag: timedelta = timedelta(0)
    samples: int = 10
    show_values: bool = False
    memory_limit: str | None = None


def common_type(left: str, right: str, tolerant: bool) -> str | None:
    """두 형을 값 손실 없이 비교할 형. 없으면 None."""
    if left == right:
        return left
    pair = {left, right}
    if pair <= _INTEGERS:
        return "HUGEINT"
    if pair <= _FLOATS:
        return "DOUBLE"
    if pair <= _LOCAL_TIMES:
        return "TIMESTAMP_NS" if "TIMESTAMP_NS" in pair else "TIMESTAMP"
    if pair <= _TEXTS or ("VARCHAR" in pair and any(t.startswith("ENUM(") for t in pair)):
        return "VARCHAR"
    scales = [int(m[2]) if (m := _DECIMAL.match(t)) else 0 for t in (left, right)]
    exact = [t in _INTEGERS or bool(_DECIMAL.match(t)) for t in (left, right)]
    if all(exact):
        return f"DECIMAL(38,{max(scales)})"
    # 정수나 소수를 부동소수로 바꾸면 값이 깎임. 오차를 받아들인다고 적은 열만 비교함
    if tolerant and all(e or t in _FLOATS for e, t in zip(exact, (left, right), strict=True)):
        return "DOUBLE"
    return None


def compare(left_spec: str, right_spec: str, options: Options) -> dict[str, Any]:
    """비교 결과. `verdict`는 pass, fail, undecidable 가운데 하나."""
    if not options.keys:
        raise Undecidable("키 열을 하나 이상 적어야 함")
    if any(not value >= 0 for value in options.tolerance.values()):
        raise Undecidable("허용 오차는 0 이상이어야 함")
    # 큰 표도 메모리를 넘겨 디스크로 흘릴 수 있게 임시 파일 DB에 담음
    with tempfile.TemporaryDirectory(prefix="data-check-") as directory:
        connection = duckdb.connect(str(Path(directory) / "work.duckdb"))
        try:
            if options.memory_limit:
                connection.execute("SET memory_limit = ?", [options.memory_limit])
            return _compare(connection, left_spec, right_spec, options)
        finally:
            connection.close()


def _compare(
    connection: duckdb.DuckDBPyConnection, left_spec: str, right_spec: str, options: Options
) -> dict[str, Any]:
    started = datetime.now(UTC)
    left = open_source(connection, left_spec, "left_db")
    right = open_source(connection, right_spec, "right_db")
    left_types = _describe(connection, left.relation)
    right_types = _describe(connection, right.relation)
    only_left, only_right, matched = _match_columns(left_types, right_types, options)
    for column in sorted((left.lossy | right.lossy) & matched.keys() - options.tolerance.keys()):
        raise Undecidable(
            f"열 {column}은 자릿수를 정하지 않은 numeric이라 읽을 때 값이 깎임. "
            "허용 오차를 적거나, 자릿수를 정해 바꾼 뷰를 비교함"
        )
    # 사용자 열 이름이 아래 SQL의 이름(kind, n, seen 등)과 겹치지 않게 c0, c1로 바꿔 담음
    short = {column: f"c{number}" for number, column in enumerate(matched)}
    original = {name: column for column, name in short.items()}
    columns = {short[column]: shared for column, shared in matched.items()}
    select = ", ".join(f"CAST({quote(c)} AS {t}) AS {short[c]}" for c, t in matched.items())
    where = f" WHERE ({options.where})" if options.where else ""
    asked, options = (
        options,
        replace(
            options,
            keys=[short[k] for k in options.keys],
            tolerance={short[c]: v for c, v in options.tolerance.items() if c in short},
            lag_column=short[options.lag_column] if options.lag_column else None,
        ),
    )
    counts = {}
    for side, source in (("l", left), ("r", right)):
        rows = f"(SELECT * FROM {source.relation}{where})"
        connection.execute(f"CREATE TABLE {side} AS SELECT {select} FROM {rows}")
        counts[side] = _scalar(connection, f"SELECT count(*) FROM {side}")

    _classify(connection, columns, options, started)
    totals = {
        name: _scalar(connection, f"SELECT count(*) FROM diff WHERE kind = '{name}' AND NOT pending")
        for name in ("missing", "extra", "duplicated", "changed", "ambiguous")
    }
    pending = _scalar(connection, "SELECT count(*) FROM diff WHERE pending")
    changed_columns = _changed_columns(connection, columns, options)

    failures = [
        f"{label} {totals[name]}건"
        for name, label in (
            ("missing", "오른쪽에 없는 키"),
            ("extra", "오른쪽에만 있는 키"),
            ("duplicated", "양쪽의 행 수가 다른 키"),
            ("changed", "값이 다른 키"),
        )
        if totals[name]
    ]
    if only_left or only_right:
        failures.append(f"한쪽에만 있는 열: {', '.join([*only_left, *only_right])}")
    unknown = []
    if not counts["l"] and not counts["r"]:
        unknown.append("양쪽 모두 0행이라 비교한 것이 없음")
    if left.relation == right.relation:
        unknown.append("양쪽이 같은 표의 같은 시점이라 비교한 것이 없음")
    if totals["ambiguous"]:
        unknown.append(f"같은 키가 여러 행이라 허용 오차로 짝을 지을 수 없는 키 {totals['ambiguous']}건")
    if pending:
        unknown.append(f"아직 도착하지 않았을 수 있는 키 {pending}건. 지연 시간이 지난 뒤 다시 비교")
    return {
        "schema": "data-check.compare/v1",
        "verdict": "fail" if failures else "undecidable" if unknown else "pass",
        "reasons": failures + unknown,
        "started_at": started.isoformat(),
        "left": {"source": left.spec, "snapshot_id": left.snapshot_id, "rows": counts["l"]},
        "right": {"source": right.spec, "snapshot_id": right.snapshot_id, "rows": counts["r"]},
        "keys": list(asked.keys),
        "where": asked.where,
        "compared_columns": list(matched),
        "ignored_columns": list(asked.ignore),
        "tolerance": dict(asked.tolerance),
        "columns_only_in_left": only_left,
        "columns_only_in_right": only_right,
        "differences": {**totals, "pending": pending},
        "changed_columns": {original[c]: count for c, count in changed_columns.items()},
        "samples": _samples(connection, columns, options, original),
    }


def _match_columns(
    left: Mapping[str, str], right: Mapping[str, str], options: Options
) -> tuple[list[str], list[str], dict[str, str]]:
    named = [*options.keys, *options.ignore, *options.tolerance]
    if options.lag_column:
        named.append(options.lag_column)
    for column in named:
        if column not in left and column not in right:
            raise Undecidable(f"열 {column}이 양쪽 모두에 없음")
    for column in options.keys:
        if column not in left or column not in right:
            raise Undecidable(f"키 열 {column}이 한쪽에 없음")
        if column in options.ignore or column in options.tolerance:
            raise Undecidable(f"키 열 {column}은 무시하거나 오차를 둘 수 없음")
    if options.lag_column and (options.lag_column not in left or options.lag_column not in right):
        raise Undecidable(f"지연 판단 열 {options.lag_column}이 한쪽에 없음")
    if options.lag_column in options.ignore:
        raise Undecidable(f"지연 판단 열 {options.lag_column}은 무시할 수 없음")
    ignored = set(options.ignore)
    columns: dict[str, str] = {}
    for column, left_type in left.items():
        if column in ignored or column not in right:
            continue
        shared = common_type(left_type, right[column], column in options.tolerance)
        if shared is None:
            raise Undecidable(
                f"열 {column}의 형이 달라 그대로 비교할 수 없음({left_type}, {right[column]}). "
                "숫자면 허용 오차를 적고, 비교하지 않을 열이면 무시할 열로 적음"
            )
        if column in options.tolerance and not _is_number(shared):
            raise Undecidable(f"열 {column}은 숫자가 아니라 허용 오차를 둘 수 없음({shared})")
        columns[column] = shared
    return (
        [c for c in left if c not in right and c not in ignored],
        [c for c in right if c not in left and c not in ignored],
        columns,
    )


def _is_number(name: str) -> bool:
    return name in _INTEGERS or name in _FLOATS or bool(_DECIMAL.match(name))


def _classify(
    connection: duckdb.DuckDBPyConnection,
    columns: Mapping[str, str],
    options: Options,
    started: datetime,
) -> None:
    keys = ", ".join(quote(k) for k in options.keys)

    picked = ", ".join(f"coalesce(a.{quote(k)}, b.{quote(k)}) AS {quote(k)}" for k in options.keys)
    # 시간대가 없는 시각은 UTC로 봄
    connection.execute("SET TimeZone = 'UTC'")
    lag_value = (
        f"CAST({quote(options.lag_column)} AS TIMESTAMPTZ)" if options.lag_column else "NULL::TIMESTAMPTZ"
    )
    connection.execute(
        f"""
        CREATE TABLE grouped AS
        SELECT {picked}, coalesce(a.n, 0) AS ln, coalesce(b.n, 0) AS rn, a.seen
        FROM (SELECT {keys}, count(*) AS n, max({lag_value}) AS seen FROM l GROUP BY {keys}) a
        FULL JOIN (SELECT {keys}, count(*) AS n FROM r GROUP BY {keys}) b ON {_on(options, "a", "b")}
        """
    )
    values = [c for c in columns if c not in options.keys]
    different = " OR ".join(_differs(c, options.tolerance.get(c)) for c in values) or "false"
    every = ", ".join(quote(c) for c in columns)
    from_grouped = ", ".join(f"g.{quote(k)}" for k in options.keys)

    def repeated(side: str) -> str:
        several = "(FROM grouped WHERE ln = rn AND ln > 1)"
        return f"SELECT {every} FROM {side} SEMI JOIN {several} g ON {_on(options, 'g', side)}"

    # 같은 키가 여러 행이면 어느 행끼리 짝인지 알 수 없음. 행 묶음 전체가 같은지만 봄
    repeated_kind = "ambiguous" if options.tolerance else "changed"
    cutoff = (started - options.lag).isoformat()
    connection.execute(
        f"""
        CREATE TABLE diff AS
        WITH found AS (
            SELECT {keys}, seen,
                CASE WHEN rn = 0 THEN 'missing' WHEN ln = 0 THEN 'extra' ELSE 'duplicated' END AS kind
            FROM grouped WHERE ln <> rn
            UNION ALL
            SELECT {from_grouped}, g.seen, 'changed'
            FROM grouped g JOIN l a ON {_on(options, "g", "a")} JOIN r b ON {_on(options, "g", "b")}
            WHERE g.ln = 1 AND g.rn = 1 AND ({different})
            UNION ALL
            SELECT {from_grouped}, g.seen, '{repeated_kind}'
            FROM grouped g SEMI JOIN (
                ({repeated("l")} EXCEPT ALL {repeated("r")})
                UNION ALL
                ({repeated("r")} EXCEPT ALL {repeated("l")})
            ) a ON {_on(options, "g", "a")}
        )
        SELECT *, kind <> 'extra' AND coalesce(seen >= TIMESTAMPTZ '{cutoff}', false) AS pending FROM found
        """
    )


def _on(options: Options, left: str, right: str) -> str:
    return " AND ".join(f"{left}.{quote(k)} IS NOT DISTINCT FROM {right}.{quote(k)}" for k in options.keys)


def _differs(column: str, tolerance: float | None) -> str:
    a, b = f"a.{quote(column)}", f"b.{quote(column)}"
    if tolerance is None:
        return f"{a} IS DISTINCT FROM {b}"
    # 1.01 - 1.0처럼 부동소수 뺄셈에서 생기는 아주 작은 넘침은 허용 오차 안으로 침
    limit = tolerance * (1 + 1e-6)
    return f"({a} IS DISTINCT FROM {b} AND coalesce(abs({a} - {b}) > {limit!r}, true))"


def _changed_columns(
    connection: duckdb.DuckDBPyConnection, columns: Mapping[str, str], options: Options
) -> dict[str, int]:
    values = [c for c in columns if c not in options.keys]
    if not values:
        return {}
    counted = ", ".join(f"count(*) FILTER ({_differs(c, options.tolerance.get(c))})" for c in values)
    row = connection.execute(f"SELECT {counted} FROM {_pairs(options)}").fetchone()
    assert row is not None  # noqa: S101
    return {column: count for column, count in zip(values, row, strict=True) if count}


def _pairs(options: Options) -> str:
    """값이 다른 키 가운데 양쪽에 한 행씩 있어 짝이 분명한 것."""

    single = (
        "(SELECT diff.* FROM diff SEMI JOIN (FROM grouped WHERE ln = 1 AND rn = 1) g "
        f"ON {_on(options, 'diff', 'g')} WHERE kind = 'changed' AND NOT pending)"
    )
    return f"{single} d JOIN l a ON {_on(options, 'd', 'a')} JOIN r b ON {_on(options, 'd', 'b')}"


def _samples(
    connection: duckdb.DuckDBPyConnection,
    columns: Mapping[str, str],
    options: Options,
    original: Mapping[str, str],
) -> dict[str, list[dict[str, Any]]]:
    names = [original[k] for k in options.keys]
    keys = ", ".join(quote(k) for k in options.keys)
    samples: dict[str, list[dict[str, Any]]] = {}
    for kind in ("missing", "extra", "duplicated", "changed", "ambiguous"):
        rows = connection.execute(
            f"SELECT {keys} FROM diff WHERE kind = '{kind}' AND NOT pending "
            f"ORDER BY ALL LIMIT {int(options.samples)}"
        ).fetchall()
        if rows:
            samples[kind] = [dict(zip(names, map(_plain, row), strict=True)) for row in rows]
    values = [c for c in columns if c not in options.keys]
    if options.show_values and values and "changed" in samples:
        shown = ", ".join(
            f"a.{quote(c)}, b.{quote(c)}, {_differs(c, options.tolerance.get(c))}" for c in values
        )
        picked = ", ".join(f"d.{quote(k)}" for k in options.keys)
        detailed = []
        for row in connection.execute(
            f"SELECT {picked}, {shown} FROM {_pairs(options)} ORDER BY {picked} LIMIT {int(options.samples)}"
        ).fetchall():
            size = len(options.keys)
            entry: dict[str, Any] = dict(zip(names, map(_plain, row[:size]), strict=True))
            entry["values"] = {
                original[column]: {"left": _plain(row[size + 3 * i]), "right": _plain(row[size + 3 * i + 1])}
                for i, column in enumerate(values)
                if row[size + 3 * i + 2]
            }
            detailed.append(entry)
        if detailed:
            samples["changed"] = detailed
    return samples


def _plain(value: Any) -> Any:
    return value if value is None or isinstance(value, bool | int | str) else str(value)


def _describe(connection: duckdb.DuckDBPyConnection, relation: str) -> dict[str, str]:
    return {row[0]: row[1] for row in connection.execute(f"DESCRIBE SELECT * FROM {relation}").fetchall()}


def _scalar(connection: duckdb.DuckDBPyConnection, query: str) -> int:
    row = connection.execute(query).fetchone()
    assert row is not None  # noqa: S101
    return int(row[0])
