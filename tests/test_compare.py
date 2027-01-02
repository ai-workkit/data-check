import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from pyiceberg.catalog import Catalog

from data_check.cli import main
from data_check.compare import Options, common_type, compare
from data_check.errors import Undecidable


@pytest.fixture
def pair(tmp_path: Path):
    def run(left: dict, right: dict, **options):
        for name, data in (("l", left), ("r", right)):
            table = data if isinstance(data, pa.Table) else pa.table(data)
            pq.write_table(table, tmp_path / f"{name}.parquet")
        options.setdefault("keys", ["id"])
        return compare(f"parquet:{tmp_path}/l.parquet", f"parquet:{tmp_path}/r.parquet", Options(**options))

    return run


def test_same_rows_in_other_order_pass(pair):
    result = pair({"id": [1, 2], "v": ["a", None]}, {"id": [2, 1], "v": [None, "a"]})
    assert result["verdict"] == "pass"
    assert result["reasons"] == []


def test_each_kind_of_difference_is_counted_separately(pair):
    result = pair(
        {"id": [1, 2, 3, 4], "v": ["a", "b", "c", "d"]},
        {"id": [2, 3, 3, 4, 5], "v": ["b", "c", "c", None, "e"]},
    )
    assert result["verdict"] == "fail"
    assert result["differences"] == {
        "missing": 1, "extra": 1, "duplicated": 1, "changed": 1, "ambiguous": 0, "pending": 0,
    }  # fmt: skip
    assert result["samples"]["missing"] == [{"id": 1}]
    assert result["samples"]["extra"] == [{"id": 5}]
    assert result["samples"]["duplicated"] == [{"id": 3}]
    assert result["samples"]["changed"] == [{"id": 4}]
    assert result["changed_columns"] == {"v": 1}


def test_repeated_keys_compare_as_a_group(pair):
    same = pair({"id": [1, 1], "v": ["a", "b"]}, {"id": [1, 1], "v": ["b", "a"]})
    assert same["verdict"] == "pass"
    swapped = pair({"id": [1, 1], "v": ["a", "b"]}, {"id": [1, 1], "v": ["a", "a"]})
    assert (swapped["verdict"], swapped["differences"]["changed"]) == ("fail", 1)


def test_repeated_keys_with_tolerance_are_undecidable(pair):
    result = pair({"id": [1, 1], "v": [1.0, 2.0]}, {"id": [1, 1], "v": [1.0, 2.001]}, tolerance={"v": 0.01})
    assert (result["verdict"], result["differences"]["ambiguous"]) == ("undecidable", 1)


def test_null_keys_are_matched(pair):
    assert pair({"id": [None, 1], "v": ["a", "b"]}, {"id": [1, None], "v": ["b", "a"]})["verdict"] == "pass"
    changed = pair({"id": [None, 1], "v": ["a", "b"]}, {"id": [1, None], "v": ["b", "z"]})
    assert changed["samples"]["changed"] == [{"id": None}]


def test_composite_key(pair):
    left = {"a": [1, 1], "b": [1, 2], "v": [1, 2]}
    right = {"a": [1, 1], "b": [1, 2], "v": [1, 3]}
    result = pair(left, right, keys=["a", "b"], show_values=True)
    assert result["samples"]["changed"] == [{"a": 1, "b": 2, "values": {"v": {"left": 2, "right": 3}}}]


def test_values_are_hidden_by_default(pair):
    result = pair({"id": [1], "v": ["zebra-1"]}, {"id": [1], "v": ["zebra-2"]})
    assert "zebra" not in json.dumps(result)


def test_tolerance_and_its_edges(pair):
    nan, inf = float("nan"), float("inf")
    left = {"id": [1, 2, 3, 4, 5], "v": [1.0, 1.0, nan, inf, None]}
    right = {"id": [1, 2, 3, 4, 5], "v": [1.005, 1.02, nan, inf, 1.0]}
    result = pair(left, right, tolerance={"v": 0.01})
    assert result["samples"]["changed"] == [{"id": 2}, {"id": 5}]


def test_ignored_column_and_one_sided_column(pair):
    left, right = {"id": [1], "v": [1], "loaded": [1]}, {"id": [1], "v": [1], "loaded": [2], "new": [1]}
    result = pair(left, right, ignore=["loaded"])
    assert (result["verdict"], result["columns_only_in_right"]) == ("fail", ["new"])
    assert pair(left, right, ignore=["loaded", "new"])["verdict"] == "pass"


def test_nothing_to_compare_is_not_a_pass(pair):
    empty = pa.table({"id": pa.array([], pa.int64())})
    assert pair(empty, empty)["verdict"] == "undecidable"
    assert pair({"id": [1]}, {"id": [1]}, where="id > 1")["verdict"] == "undecidable"


def test_where_applies_to_both_sides(pair):
    assert pair({"id": [1, 2]}, {"id": [1]}, where="id < 2 OR false")["verdict"] == "pass"


def test_recent_rows_wait_but_old_rows_fail(pair):
    now = datetime.now(UTC)
    old, new = now - timedelta(hours=2), now - timedelta(minutes=1)
    left = {"id": [1, 2, 3], "at": [old, new, new], "v": [1, 1, 1]}
    right = {"id": [1, 3], "at": [old, new], "v": [1, 0]}
    options = {"lag_column": "at", "lag": timedelta(minutes=10)}
    waiting = pair(left, right, **options)
    assert (waiting["verdict"], waiting["differences"]["pending"]) == ("undecidable", 2)
    assert waiting["changed_columns"] == {}
    lost = pair(left, {"id": [2, 3], "at": [new, new], "v": [1, 1]}, **options)
    assert (lost["verdict"], lost["differences"]["missing"]) == ("fail", 1)


def test_lag_reads_naive_times_as_utc(pair):
    naive = datetime.now(UTC).replace(tzinfo=None) - timedelta(minutes=1)
    options = {"lag_column": "at", "lag": timedelta(minutes=10)}
    result = pair({"id": [1, 2], "at": [naive] * 2}, {"id": [1], "at": [naive]}, **options)
    assert result["differences"]["pending"] == 1


@pytest.mark.parametrize(
    ("left", "right", "tolerant", "expected"),
    [
        ("INTEGER", "BIGINT", False, "HUGEINT"),
        ("DECIMAL(10,2)", "DECIMAL(12,4)", False, "DECIMAL(38,4)"),
        ("BIGINT", "DOUBLE", False, None),
        ("BIGINT", "DOUBLE", True, "DOUBLE"),
        ("DECIMAL(10,2)", "VARCHAR", True, None),
        ("TIMESTAMP", "TIMESTAMP WITH TIME ZONE", False, None),
        ("TIMESTAMP_NS", "TIMESTAMP", False, "TIMESTAMP_NS"),
        ("UUID", "VARCHAR", False, "VARCHAR"),
    ],
)
def test_common_type(left, right, tolerant, expected):
    assert common_type(left, right, tolerant) == expected


@pytest.mark.parametrize(
    "options",
    [
        {"keys": []},
        {"keys": ["none"]},
        {"ignore": ["typo"]},
        {"ignore": ["id"]},
        {"tolerance": {"name": 0.1}},
        {"tolerance": {"v": -1.0}},
        {"tolerance": {"v": float("nan")}},
        {"lag_column": "typo", "lag": timedelta(1)},
    ],
)
def test_wrong_options_are_undecidable(pair, options):
    with pytest.raises(Undecidable):
        pair({"id": [1], "v": [1], "name": ["a"]}, {"id": [1], "v": [1], "name": ["a"]}, **options)


def test_quoted_column_names(pair):
    odd = 'we"ird, name'
    assert pair({"id": [1], odd: [1]}, {"id": [1], odd: [2]})["changed_columns"] == {odd: 1}


def test_iceberg_snapshots_and_tags(lake: Catalog):
    first = pa.table({"id": pa.array([1, 2]), "v": ["a", "b"]})
    table = lake.create_table("shop.orders", schema=first.schema)
    table.append(first)
    before = table.current_snapshot().snapshot_id
    table.manage_snapshots().create_tag(before, "before").commit()
    table.append(pa.table({"id": pa.array([3]), "v": ["c"]}))
    name = "iceberg:lake.shop.orders"
    for left in (f"{name}@{before}", f"{name}@before"):
        result = compare(left, name, Options(keys=["id"]))
        assert (result["verdict"], result["differences"]["extra"]) == ("fail", 1)
        assert result["left"]["snapshot_id"] == before
    # 자기 자신과 비교한 것은 통과가 아님
    assert compare(name, f"{name}@main", Options(keys=["id"]))["verdict"] == "undecidable"
    table.manage_snapshots().rollback_to_snapshot(before).commit()
    table.append(pa.table({"id": pa.array([3]), "v": ["c"]}))
    assert (
        compare(name, f"{name}@{table.metadata.snapshots[1].snapshot_id}", Options(keys=["id"]))["verdict"]
        == "pass"
    )
    for wrong in (f"{name}@", f"{name}@nope", f"{name}@1", "iceberg:lake.shop.none", "iceberg:orders"):
        with pytest.raises(Undecidable):
            compare(wrong, name, Options(keys=["id"]))


def test_postgres_to_iceberg_finds_the_missing_change(postgres, lake: Catalog, monkeypatch, capsys):
    monkeypatch.setenv("SHOP_DSN", postgres)
    writer = duckdb.connect()
    writer.execute("INSTALL postgres")
    writer.execute("LOAD postgres")
    writer.execute(f"ATTACH '{postgres}' AS pg (TYPE postgres)")
    writer.execute("CREATE TABLE pg.public.orders (id BIGINT, amount DECIMAL(12,2), updated TIMESTAMPTZ)")
    writer.execute(
        "INSERT INTO pg.public.orders "
        "SELECT i, i * 1.5, TIMESTAMPTZ '2026-01-01 00:00:00+00' FROM range(1, 101) t(i)"
    )
    writer.execute("SET TimeZone = 'UTC'")
    copied = writer.sql("SELECT * FROM pg.public.orders WHERE id <> 42").to_arrow_table()
    lake.create_table("shop.orders", schema=copied.schema).append(copied)
    arguments = ["compare", "--left", "postgres:SHOP_DSN/public.orders", "--key", "id"]
    assert main([*arguments, "--right", "iceberg:lake.shop.orders"]) == 1
    assert '{"id": 42}' in capsys.readouterr().out
    assert main([*arguments, "--right", "iceberg:lake.shop.orders", "--where", "id <> 42"]) == 0


def test_postgres_errors_do_not_show_the_password(postgres, monkeypatch, capsys):
    monkeypatch.setenv("SHOP_DSN", postgres.replace("secret-pass", "wrong-secret"))
    assert main(["compare", "--left", "postgres:SHOP_DSN/a.b", "--right", "parquet:x", "--key", "id"]) == 2
    output = capsys.readouterr()
    assert "wrong-secret" not in output.out + output.err
    monkeypatch.setenv("SHOP_DSN", postgres)
    assert (
        main(["compare", "--left", "postgres:SHOP_DSN/public.none", "--right", "parquet:x", "--key", "id"])
        == 2
    )
    assert "secret-pass" not in capsys.readouterr().out


@pytest.mark.parametrize("name", ["kind", "KIND", "n", "seen", "ln", "rn", "pending", "c0", "c1", "g", "l"])
def test_key_names_do_not_collide_with_internal_names(pair, name):
    left = {name: [1, 2, 3, 3], "id": [1, 2, 3, 3], "v": [1, 2, 3, 3]}
    right = {name: [1, 4, 3], "id": [1, 4, 3], "v": [9, 4, 3]}
    result = pair(left, right, keys=[name, "id"], show_values=True)
    assert result["differences"] == {
        "missing": 1, "extra": 1, "duplicated": 1, "changed": 1, "ambiguous": 0, "pending": 0,
    }  # fmt: skip
    assert result["samples"]["changed"] == [{name: 1, "id": 1, "values": {"v": {"left": 1, "right": 9}}}]
    assert pair(left, left, keys=[name, "id"], where=f'"{name}" < 9')["verdict"] == "pass"


def test_tolerance_ignores_float_subtraction_noise(pair):
    left, right = {"id": [1, 2], "v": [1.0, 1.0]}, {"id": [1, 2], "v": [1.01, 1.0101]}
    assert pair(left, right, tolerance={"v": 0.01})["samples"]["changed"] == [{"id": 2}]


def test_parquet_files_with_different_columns_are_all_read(tmp_path):
    pq.write_table(pa.table({"id": [1], "v": [1]}), tmp_path / "a1.parquet")
    pq.write_table(pa.table({"id": [2], "v": [2], "new": [1]}), tmp_path / "a2.parquet")
    pq.write_table(pa.table({"id": [3], "v": [1.6]}), tmp_path / "b2.parquet")
    pq.write_table(pa.table({"id": [1, 2], "v": [1, 2]}), tmp_path / "right.parquet")
    right = f"parquet:{tmp_path}/right.parquet"
    result = compare(f"parquet:{tmp_path}/a*.parquet", right, Options(keys=["id"]))
    assert (result["verdict"], result["columns_only_in_left"]) == ("fail", ["new"])
    with pytest.raises(Undecidable):
        compare(f"parquet:{tmp_path}/[ab]*.parquet", right, Options(keys=["id"], ignore=["new"]))


def test_postgres_numeric_without_precision_needs_a_tolerance(postgres, monkeypatch):
    monkeypatch.setenv("SHOP_DSN", postgres)
    writer = duckdb.connect()
    writer.execute("LOAD postgres")
    writer.execute(f"ATTACH '{postgres}' AS pg (TYPE postgres)")
    for name, cents in (("n1", "01"), ("n2", "99")):
        writer.execute(
            f"CALL postgres_execute('pg', 'CREATE TABLE {name} AS SELECT 1::bigint AS id, "
            f"12345678901234567.{cents}::numeric AS amount, 1.5::float8 AS rate')"
        )
    left, right = "postgres:SHOP_DSN/n1", "postgres:SHOP_DSN/public.n2"
    with pytest.raises(Undecidable, match="amount"):
        compare(left, right, Options(keys=["id"]))
    assert compare(left, right, Options(keys=["id"], ignore=["amount"]))["verdict"] == "pass"
    assert compare(left, right, Options(keys=["id"], tolerance={"amount": 1}))["verdict"] == "pass"


def test_row_values_stay_out_of_errors_and_file_failures_are_not_differences(tmp_path, capsys):
    pq.write_table(pa.table({"id": ["zebra-1"]}), tmp_path / "a.parquet")
    pq.write_table(pa.table({"id": ["zebra-1"]}), tmp_path / "b.parquet")
    base = ["compare", "--left", f"parquet:{tmp_path}/a.parquet", "--right", f"parquet:{tmp_path}/b.parquet"]
    base += ["--key", "id"]
    assert main([*base, "--where", "CAST(id AS INT) > 0"]) == 2
    assert main([*base, "--where", "error('x' || id)"]) == 2
    assert "zebra" not in capsys.readouterr().out
    assert main([*base, "--json", str(tmp_path / "none" / "r.json")]) == 2
    assert "통과" in capsys.readouterr().out


@pytest.fixture
def large(tmp_path: Path) -> list[str]:
    """100MB 안에서 비교하지 못해 디스크를 써야 하는 두 표. 한 행이 없고 한 행의 값이 다름."""
    for name, where, more in (("l", "true", 0), ("r", "i <> 7", 1)):
        duckdb.sql(
            f"COPY (SELECT i AS id, md5(i::VARCHAR) AS v, CASE i WHEN 11 THEN {more} ELSE 0 END AS n "
            f"FROM range(1000000) t(i) WHERE {where}) TO '{tmp_path}/{name}.parquet' (FORMAT parquet)"
        )
    return ["compare", "--left", f"parquet:{tmp_path}/l.parquet", "--right", f"parquet:{tmp_path}/r.parquet"]


def _connect_with(monkeypatch: pytest.MonkeyPatch, *settings: str) -> None:
    connect = duckdb.connect

    def connected(path: str) -> duckdb.DuckDBPyConnection:
        connection = connect(path)
        # 모자라는 메모리는 스레드 수에 따라 달라짐
        for setting in ("SET threads = 2", *settings):
            connection.execute(setting)
        return connection

    monkeypatch.setattr("data_check.compare.duckdb.connect", connected)


def test_memory_limit_moves_to_disk_and_finishes(large, tmp_path, monkeypatch):
    output = tmp_path / "out.json"
    command = [*large, "--key", "id", "--memory-limit", "100MB", "--json", str(output)]
    _connect_with(monkeypatch)
    assert main(command) == 1
    result = json.loads(output.read_text())
    assert (result["left"]["rows"], result["right"]["rows"]) == (1_000_000, 999_999)
    assert result["samples"] == {"missing": [{"id": 7}], "changed": [{"id": 11}]}


def test_running_out_of_memory_and_disk_is_undecidable(large, monkeypatch, capsys):
    _connect_with(monkeypatch, "SET max_temp_directory_size = '0KB'")
    assert main([*large, "--key", "id", "--memory-limit", "100MB"]) == 2
    shown = capsys.readouterr().out
    assert "--memory-limit을 늘리거나 --where로" in shown
    assert "SET " not in shown
