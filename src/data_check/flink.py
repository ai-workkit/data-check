"""Flink의 checkpoint·savepoint에서 되감을 지점의 번호를 읽음."""

from __future__ import annotations

import re
import struct
from collections.abc import Iterable
from pathlib import Path

from data_check.errors import Undecidable

# Flink의 Checkpoints 클래스가 쓰는 앞부분: 매직(int), 형식 판(int), checkpoint 번호(long). 빅엔디언
_MAGIC = 0x4960672D
_HEADER = struct.Struct(">Iiq")
# 1판은 1.2 이전이라 번호 뒤의 꼴이 다르고, 7판부터는 아직 확인하지 않음
_VERSIONS = range(2, 7)


def _metadata_file(path: str) -> Path:
    file = Path(path.removeprefix("file://"))
    return file / "_metadata" if file.is_dir() else file


def read_waiting_manifests(path: str, folders: Iterable[str]) -> dict[str, int]:
    """savepoint가 품은, 아직 표에 커밋되지 않은 manifest의 경로와 checkpoint 번호.

    Iceberg의 두 sink는 manifest 경로를 상태에 글자 그대로 적고 파일 이름에 번호를 넣음
    (jobId-operatorId-subtask-attempt-checkpointId-count.avro). 상태가 작으면 `_metadata` 안에 있음.
    """
    file = _metadata_file(path)
    try:
        content = file.read_bytes()
    except OSError as error:
        raise Undecidable(f"savepoint를 읽지 못함: {file} ({error.strerror})") from error
    found = {}
    for folder in folders:
        pattern = re.escape(folder.rstrip("/").encode()) + rb"/[^\x00-\x1f]*?-\d{5}-\d+-(\d+)-\d{5}\.avro"
        for match in re.finditer(pattern, content):
            found[match[0].decode(errors="replace")] = int(match[1])
    return found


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
