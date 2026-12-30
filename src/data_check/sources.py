"""비교할 표를 읽음. 어느 쪽에도 쓰지 않음."""

from __future__ import annotations

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass
from urllib.parse import urlsplit

import duckdb
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchTableError
from pyiceberg.table import Table

from data_check.errors import Undecidable

_ENV_NAME = re.compile(r"[A-Za-z_][A-Za-z0-9_]*\Z")


def quote(name: str) -> str:
    """SQL 식별자로 감쌈."""
    return '"' + name.replace('"', '""') + '"'


def literal(value: str) -> str:
    """SQL 문자열로 감쌈."""
    return "'" + value.replace("'", "''") + "'"


@dataclass(frozen=True)
class Source:
    """읽을 표 하나. `relation`은 FROM 뒤에 그대로 쓰는 SQL."""

    spec: str
    relation: str
    snapshot_id: int | None = None
    # 읽으면서 값이 깎이는 열. 허용 오차를 적은 때만 비교함
    lossy: frozenset[str] = frozenset()


def load_iceberg(name: str) -> Table:
    """`카탈로그.네임스페이스.표`를 엶. 카탈로그 접속 정보는 pyiceberg 설정에서 읽음."""
    parts = name.split(".")
    if len(parts) < 3 or not all(parts):
        raise Undecidable(f"Iceberg 표는 카탈로그.네임스페이스.표로 적어야 함: {name}")
    try:
        return load_catalog(parts[0]).load_table(tuple(parts[1:]))
    except NoSuchTableError as error:
        raise Undecidable(f"Iceberg 표가 없음: {name}") from error


def open_source(connection: duckdb.DuckDBPyConnection, spec: str, alias: str) -> Source:
    """`종류:위치`를 읽어 연결에 붙임. `alias`는 이 표가 쓸 이름(왼쪽과 오른쪽이 달라야 함)."""
    kind, separator, rest = spec.partition(":")
    if not separator or not rest:
        raise Undecidable(f"표는 종류:위치로 적어야 함(iceberg, postgres, parquet): {spec}")
    if kind == "iceberg":
        return _open_iceberg(connection, spec, rest, alias)
    if kind == "postgres":
        return _open_postgres(connection, spec, rest, alias)
    if kind == "parquet":
        # 파일마다 열이 다르면 첫 파일에 맞춰 버리는 대신 모두 합쳐 읽음
        return Source(spec, f"read_parquet({literal(rest)}, union_by_name=true)")
    raise Undecidable(f"모르는 종류 {kind}. iceberg, postgres, parquet만 읽음")


def _open_iceberg(connection: duckdb.DuckDBPyConnection, spec: str, rest: str, alias: str) -> Source:
    name, marked, ref = rest.partition("@")
    if marked and not ref:
        raise Undecidable(f"@ 뒤가 비어 있음: {spec}. 스냅샷 번호나 태그가 든 변수가 비었는지 확인")
    table = load_iceberg(name)
    metadata = table.metadata
    if ref.isdigit():
        snapshot_id: int | None = int(ref)
    elif ref:
        if ref not in metadata.refs:
            raise Undecidable(f"{name}에 브랜치나 태그 {ref}이 없음")
        snapshot_id = metadata.refs[ref].snapshot_id
    else:
        snapshot_id = metadata.current_snapshot_id
    if snapshot_id is None:
        raise Undecidable(f"{name}에 스냅샷이 없음. 아직 아무것도 쓰지 않은 표")
    if metadata.snapshot_by_id(snapshot_id) is None:
        raise Undecidable(f"{name}에 스냅샷 {snapshot_id}이 없음. 만료됐을 수 있음")
    connection.execute("INSTALL iceberg")
    connection.execute("LOAD iceberg")
    location = table.metadata_location
    scheme = urlsplit(location).scheme
    if scheme in ("s3", "s3a", "s3n"):
        connection.execute("INSTALL httpfs")
        connection.execute("LOAD httpfs")
        _create_s3_secret(connection, f"{alias}_s3", metadata.location, table.io.properties)
    elif scheme not in ("", "file"):
        raise Undecidable(f"{scheme} 저장소는 아직 읽지 못함. S3 호환 저장소와 로컬 파일만 읽음")
    relation = f"iceberg_scan({literal(location)}, snapshot_from_id={snapshot_id})"
    return Source(spec, relation, snapshot_id)


def _create_s3_secret(
    connection: duckdb.DuckDBPyConnection, name: str, scope: str, properties: Mapping[str, object]
) -> None:
    options = [f"SCOPE {literal(scope)}"]
    key = properties.get("s3.access-key-id")
    if key:
        options += [
            f"KEY_ID {literal(str(key))}",
            f"SECRET {literal(str(properties['s3.secret-access-key']))}",
        ]
        if token := properties.get("s3.session-token"):
            options.append(f"SESSION_TOKEN {literal(str(token))}")
    else:
        connection.execute("INSTALL aws")
        connection.execute("LOAD aws")
        options.append("PROVIDER credential_chain")
    if region := properties.get("s3.region") or properties.get("client.region"):
        options.append(f"REGION {literal(str(region))}")
    if endpoint := properties.get("s3.endpoint"):
        parsed = urlsplit(str(endpoint))
        options.append(f"ENDPOINT {literal(parsed.netloc or str(endpoint))}")
        options.append(f"USE_SSL {str(parsed.scheme != 'http').lower()}")
        # AWS가 아닌 S3 호환 저장소는 버킷 이름을 호스트에 붙이지 못하는 경우가 많음
        options.append("URL_STYLE 'path'")
    connection.execute(f"CREATE OR REPLACE SECRET {quote(name)} (TYPE s3, {', '.join(options)})")


def _open_postgres(connection: duckdb.DuckDBPyConnection, spec: str, rest: str, alias: str) -> Source:
    variable, _, table = rest.partition("/")
    schema, _, name = table.rpartition(".")
    if not _ENV_NAME.match(variable) or not name:
        raise Undecidable("Postgres는 postgres:환경변수/스키마.표로 적어야 함. 접속 주소는 환경 변수에 둠")
    dsn = os.environ.get(variable)
    if not dsn:
        raise Undecidable(f"환경 변수 {variable}이 비어 있음")
    connection.execute("INSTALL postgres")
    connection.execute("LOAD postgres")
    try:
        connection.execute(f"ATTACH {literal(dsn)} AS {quote(alias)} (TYPE postgres, READ_ONLY)")
    except duckdb.Error:
        # DuckDB의 오류 글에는 비밀번호가 든 접속 주소가 섞일 수 있어 옮기지 않음
        raise Undecidable(f"Postgres에 접속하지 못함. 환경 변수 {variable}의 주소와 권한을 확인") from None
    schema = schema or "public"
    # 자릿수가 없거나 38자리를 넘는 numeric은 DuckDB가 DOUBLE로 읽어 값이 깎임
    query = (
        "SELECT a.attname, format_type(a.atttypid, a.atttypmod) FROM pg_attribute a "
        "JOIN pg_class c ON c.oid = a.attrelid JOIN pg_namespace n ON n.oid = c.relnamespace "
        f"WHERE n.nspname = {literal(schema)} AND c.relname = {literal(name)} "
        "AND a.attnum > 0 AND NOT a.attisdropped"
    )
    relation = f"{quote(alias)}.{quote(schema)}.{quote(name)}"
    original = dict(
        connection.execute(f"SELECT * FROM postgres_query({literal(alias)}, {literal(query)})").fetchall()
    )
    read = connection.execute(f"DESCRIBE SELECT * FROM {relation}").fetchall()
    lossy = {c for c, t, *_ in read if "DOUBLE" in t and original.get(c, "").startswith("numeric")}
    return Source(spec, relation, lossy=frozenset(lossy))
