"""Flink의 checkpoint·savepoint 파일과 REST API를 읽음. 읽기만 함."""

from __future__ import annotations

import json
import re
import struct
import urllib.error
import urllib.request
from collections.abc import Collection, Iterable, Iterator
from dataclasses import dataclass
from email.message import Message
from pathlib import Path
from typing import IO, Any
from urllib.parse import urlsplit

from data_check.errors import Undecidable

# Flink의 Checkpoints 클래스가 쓰는 앞부분: 매직(int), 형식 판(int), checkpoint 번호(long). 빅엔디언
_MAGIC = 0x4960672D
_HEADER = struct.Struct(">Iiq")
# checkpoint를 켜지 않은 작업의 간격. CheckpointCoordinatorConfiguration.DISABLED_CHECKPOINT_INTERVAL
_DISABLED_INTERVAL = 2**63 - 1
# 1판은 1.2 이전이라 번호 뒤의 꼴이 다르고, 7판부터는 아직 확인하지 않음
_VERSIONS = range(2, 7)
# FlinkSink와 IcebergSink(Flink의 CommitterOperator)가 커밋을 기다리는 manifest를 두는 operator 상태의 이름
_SINK_STATES = (b"iceberg-files-committer-state", b"streaming_committer_raw_states")
# operator 상태의 앞에 적는 형식 판. 6판부터 압축 여부가 있고, 7판부터는 아직 확인하지 않음
_COMPRESSION_SINCE = 6


def _metadata_file(path: str) -> Path:
    file = Path(path.removeprefix("file://"))
    return file / "_metadata" if file.is_dir() else file


def _read_metadata(path: str) -> bytes:
    file = _metadata_file(path)
    try:
        return file.read_bytes()
    except OSError as error:
        raise Undecidable(f"savepoint를 읽지 못함: {file} ({error.strerror})") from error


class _Cursor:
    """Java의 DataOutputStream이 쓴 값을 차례로 읽음. 끝을 넘으면 ValueError."""

    def __init__(self, content: bytes, at: int) -> None:
        self.content, self.at = content, at

    def take(self, size: int) -> bytes:
        if size < 0 or self.at + size > len(self.content):
            raise ValueError("끝을 넘음")
        self.at += size
        return self.content[self.at - size : self.at]

    def number(self, size: int) -> int:
        return int.from_bytes(self.take(size), signed=True)

    def utf(self) -> bytes:
        return self.take(int.from_bytes(self.take(2)))


@dataclass(frozen=True)
class _SinkState:
    """`_metadata`에서 sink의 상태 하나가 차지하는 자리와, 읽을 수 없으면 그 까닭."""

    start: int
    end: int
    unread: str | None


def _sink_state(content: bytes, start: int) -> _SinkState | None:
    """`start`에서 시작하는 operator 상태. sink의 것이 아니면 None, 아는 꼴이 아니면 ValueError.

    상태 이름과 항목의 위치는 상태를 압축하거나 파일로 빼도 `_metadata`에 그대로 적힘.
    Flink의 MetadataV2V3SerializerBase.serializeOperatorStateHandle과 serializeStreamStateHandle의 꼴.
    """
    cursor = _Cursor(content, start)
    merged = cursor.number(1) == 17
    waiting: int | None = None
    for _ in range(cursor.number(4)):
        name = cursor.utf()
        if cursor.number(1) not in (0, 1, 2):
            raise ValueError("모르는 나눔 방식")
        items = cursor.number(4)
        cursor.take(8 * items)
        if name in _SINK_STATES:
            waiting = (waiting or 0) + items
    if waiting is None:
        return None
    if merged:
        cursor.utf()
        cursor.utf()
        cursor.take(1)
    unread = _unread_stream(cursor)
    return _SinkState(start, cursor.at, unread if waiting else None)


def _unread_stream(cursor: _Cursor) -> str | None:
    """상태의 바이트가 든 곳을 지나가며, 경로를 글자로 찾을 수 없으면 그 까닭을 냄."""
    outside = "_metadata 밖의 파일에 있음"
    kind = cursor.number(1)
    if kind == 1:
        cursor.utf()
        data = cursor.take(cursor.number(4))
        version = int.from_bytes(data[:4])
        if len(data) < 5 or not 1 <= version <= _COMPRESSION_SINCE:
            return "모르는 형식임"
        return "압축돼 있음" if version == _COMPRESSION_SINCE and data[4] else None
    if kind == 2:
        cursor.take(8)
        cursor.utf()
        return outside
    if kind == 6:
        cursor.utf()
        cursor.take(8)
        return outside
    if kind == 15:
        cursor.take(8 + 8 + 4)
        cursor.utf()
        cursor.utf()
        return outside
    if kind in (0, 16):
        return None
    raise ValueError("모르는 상태 저장 방식")


def _sink_states(content: bytes) -> Iterator[_SinkState]:
    end = 0
    # 종류(4나 17)와 상태 수(int). 상태 수는 65,535개까지만 봄
    for match in re.finditer(rb"(?=[\x04\x11]\x00\x00)", content):
        if match.start() < end:
            continue
        try:
            state = _sink_state(content, match.start())
        except ValueError:
            continue
        if state:
            end = state.end
            yield state


def unread_sink_state(path: str, found: Collection[str]) -> str | None:
    """savepoint의 sink 상태에 `read_waiting_manifests`가 찾지 못했을 manifest가 있을 수 있으면 그 까닭.

    `found`는 찾은 manifest. 하나라도 있으면 상태의 자리를 몰라도 상태를 읽은 것으로 봄.
    """
    content = _read_metadata(path)
    states = list(_sink_states(content))
    reasons = {state.unread for state in states if state.unread}
    names = [match.start() for name in _SINK_STATES for match in re.finditer(name, content)]
    if any(not any(state.start <= at < state.end for state in states) for at in names):
        reasons.add("모르는 꼴로 적혀 있음")
    if not names and not found:
        reasons.add("savepoint에서 찾지 못함")
    return ", ".join(sorted(reasons)) or None


def read_waiting_manifests(path: str, folders: Iterable[str]) -> dict[str, int]:
    """savepoint가 품은, 아직 표에 커밋되지 않은 manifest의 경로와 checkpoint 번호.

    Iceberg의 두 sink는 manifest 경로를 상태에 글자 그대로 적고 파일 이름에 번호를 넣음
    (jobId-operatorId-subtask-attempt-checkpointId-count.avro). 상태가 작으면 `_metadata` 안에 있음.
    압축했거나 밖의 파일에 있는 상태의 것은 들어 있지 않음. 그런 상태가 있는지는 unread_sink_state로 봄.
    """
    content = _read_metadata(path)
    # 압축된 바이트에서는 경로처럼 보여도 가운데가 다른 글자로 바뀌어 있을 수 있음
    hidden = [state for state in _sink_states(content) if state.unread]
    found = {}
    for folder in folders:
        pattern = re.escape(folder.rstrip("/").encode()) + rb"/[^\x00-\x1f]*?-\d{5}-\d+-(\d+)-\d{5}\.avro"
        for match in re.finditer(pattern, content):
            if any(state.start <= match.start() < state.end for state in hidden):
                continue
            found[match[0].decode(errors="replace")] = int(match[1])
    return found


def savepoint_job_id(path: str) -> str | None:
    """폴더 이름에서 savepoint를 만든 작업의 job id(또는 앞 6자리)를 읽음. 알 수 없으면 None.

    Flink의 savepoint 폴더는 `savepoint-<job id 앞 6자리>-<임의값>`, 남겨 둔 checkpoint는 `<job id>/chk-N`.
    Flink Kubernetes Operator 옛 판(1.4, 1.7)의 FlinkSessionJob은 id 앞 8자리가 늘 00000000이나 ffffffff라
    그 앞 6자리로는 작업을 가르지 못함.
    """
    folder = _metadata_file(path).resolve().parent
    if found := re.fullmatch(r"savepoint-([0-9a-f]{6})-[0-9a-f]+", folder.name):
        return None if found[1] in ("000000", "ffffff") else found[1]
    if re.fullmatch(r"chk-\d+", folder.name) and re.fullmatch(r"[0-9a-f]{32}", folder.parent.name):
        return folder.parent.name
    return None


def manifest_writer(manifest: str) -> tuple[str, str]:
    """manifest 파일 이름 앞의 Flink job id와 operator id."""
    job_id, _, operator_id = manifest.rsplit("/", 1)[-1].rsplit("-", 4)[0].partition("-")
    return job_id, operator_id


def read_checkpoint_id(path: str) -> int:
    """`_metadata` 파일이나 그 파일이 든 폴더에서 checkpoint 번호를 읽음."""
    if "://" in path and not path.startswith("file://"):
        raise Undecidable(f"원격 savepoint는 직접 읽지 못함: {path}. _metadata를 내려받거나 번호를 적음")
    file = _metadata_file(path)
    try:
        with file.open("rb") as stream:
            header = stream.read(_HEADER.size)
    except OSError as error:
        raise Undecidable(f"savepoint를 읽지 못함: {file} ({error.strerror})") from error
    if len(header) < _HEADER.size:
        raise Undecidable(f"savepoint 정보가 잘려 있음: {file}")
    magic, version, checkpoint_id = _HEADER.unpack(header)
    if magic != _MAGIC:
        raise Undecidable(f"Flink savepoint 정보가 아님: {file}")
    if version not in _VERSIONS:
        raise Undecidable(f"모르는 savepoint 형식 {version}판: {file}")
    if checkpoint_id < 0:
        raise Undecidable(f"savepoint의 checkpoint 번호가 음수임: {checkpoint_id}")
    return int(checkpoint_id)


@dataclass(frozen=True)
class Job:
    """실행 중인 작업에서 커밋 진단에 쓰는 것. 시각은 모두 epoch 밀리초."""

    job_id: str
    state: str
    started_ms: int
    now_ms: int
    # 작업 그래프의 operator 이름. 어느 표에 어떤 sink로 쓰는지 가림
    operators: str
    # checkpoint를 켜지 않은 작업이면 None
    interval_ms: int | None
    timeout_ms: int
    latest_id: int | None
    latest_ms: int | None
    restored_id: int | None
    restored_ms: int | None
    failed: int
    # (시각, 예외 이름, stack trace). stack trace는 판정에만 쓰고 결과에 내보내지 않음
    errors: tuple[tuple[int, str, str], ...]
    # checkpoint 사이에 두는 최소 시간. REST에서 읽지 못하면 None
    min_pause_ms: int | None = None


class _NoRedirect(urllib.request.HTTPRedirectHandler):
    """인증 헤더가 다른 곳으로 따라가지 않게 넘겨주기를 따르지 않음."""

    def redirect_request(
        self,
        req: urllib.request.Request,
        fp: IO[bytes],
        code: int,
        msg: str,
        headers: Message,
        newurl: str,
    ) -> None:
        return None


def _headers(path: Path | None) -> dict[str, str]:
    if path is None:
        return {}
    try:
        headers = json.loads(path.read_text())
    except (OSError, ValueError) as error:
        # 토큰이 든 파일이라 내용은 옮기지 않음
        raise Undecidable(f"Flink 헤더 파일을 읽지 못함: {path} ({type(error).__name__})") from None
    if not isinstance(headers, dict) or not all(isinstance(v, str) for v in headers.values()):
        raise Undecidable(f"Flink 헤더 파일은 이름과 글자 값의 묶음이어야 함: {path}")
    return headers


class _Rest:
    def __init__(self, url: str, headers: Path | None) -> None:
        parsed = urlsplit(url)
        if parsed.scheme not in ("http", "https") or not parsed.netloc or "@" in parsed.netloc:
            raise Undecidable("Flink 주소는 http(s)://호스트:포트 꼴로 적음. 인증은 --flink-headers로 줌")
        self._url = url.rstrip("/")
        self._headers = _headers(headers)
        self._opener = urllib.request.build_opener(_NoRedirect)

    def get(self, path: str, *, missing_ok: bool = False) -> Any:
        """GET만 함. 주소에는 비밀이 들 수 있어 오류 글에는 경로만 남김."""
        request = urllib.request.Request(self._url + path, headers=self._headers)  # noqa: S310
        try:
            with self._opener.open(request, timeout=30) as response:
                return json.load(response)
        except urllib.error.HTTPError as error:
            if missing_ok and error.code == 404:
                return None
            raise Undecidable(f"Flink REST {path}: HTTP {error.code}") from None
        except (OSError, ValueError) as error:
            raise Undecidable(f"Flink REST {path}: {type(error).__name__}") from None


def _pick_job(rest: _Rest, job_id: str | None) -> str:
    if job_id is not None:
        if not re.fullmatch(r"[0-9a-f]{32}", job_id):
            raise Undecidable(f"Flink job id는 16진수 32자리임: {job_id}")
        return job_id
    finished = {"FINISHED", "CANCELED", "FAILED"}
    active = [j for j in rest.get("/jobs/overview")["jobs"] if j["state"] not in finished]
    if len(active) != 1:
        found = [f"{j['jid']}({j['name']})" for j in active]
        raise Undecidable(f"실행 중인 작업이 하나가 아님. --job-id로 고름: {found}")
    return str(active[0]["jid"])


def read_job(url: str, job_id: str | None = None, headers: Path | None = None) -> Job:
    """REST API에서 작업 상태, checkpoint, 최근 예외를 읽음."""
    rest = _Rest(url, headers)
    picked = _pick_job(rest, job_id)
    try:
        detail = rest.get(f"/jobs/{picked}")
        # checkpoint를 켜지 않은 작업은 간격이 아주 큰 값이거나 404
        config = rest.get(f"/jobs/{picked}/checkpoints/config", missing_ok=True)
        if config and int(config["interval"]) >= _DISABLED_INTERVAL:
            config = None
        stats = rest.get(f"/jobs/{picked}/checkpoints", missing_ok=True) if config else None
        history = rest.get(f"/jobs/{picked}/exceptions?maxExceptions=20")
        latest = (stats or {}).get("latest") or {}
        completed, restored = latest.get("completed") or {}, latest.get("restored") or {}
        names = [v["name"] for v in detail["vertices"]]
        names += [n.get("description", "") for n in (detail.get("plan") or {}).get("nodes", [])]
        errors = []
        for entry in (history.get("exceptionHistory") or {}).get("entries", []):
            group = [entry, *entry.get("concurrentExceptions", [])]
            trace = "\n".join(str(e.get("stacktrace", "")) for e in group)
            errors.append((int(entry["timestamp"]), str(entry.get("exceptionName", "")), trace))
        return Job(
            job_id=picked,
            state=str(detail["state"]),
            started_ms=int(detail["start-time"]),
            now_ms=int(detail["now"]),
            operators="\n".join(names),
            interval_ms=int(config["interval"]) if config else None,
            timeout_ms=int(config["timeout"]) if config else 0,
            latest_id=int(completed["id"]) if completed else None,
            latest_ms=int(completed["latest_ack_timestamp"]) if completed else None,
            restored_id=int(restored["id"]) if restored else None,
            restored_ms=int(restored["restore_timestamp"]) if restored else None,
            failed=int(((stats or {}).get("counts") or {}).get("failed", 0)),
            errors=tuple(errors),
            min_pause_ms=int(config["min_pause"]) if config and "min_pause" in config else None,
        )
    except (KeyError, TypeError, AttributeError, ValueError) as error:
        # 오류 글에는 응답의 값이 섞일 수 있어 종류만 남김
        raise Undecidable(f"Flink REST 응답의 꼴이 다름({type(error).__name__})") from None
