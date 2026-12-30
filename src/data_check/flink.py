"""Flink의 checkpoint·savepoint에서 되감을 지점의 번호를 읽음."""

from __future__ import annotations

import struct
from pathlib import Path

from data_check.errors import Undecidable

# Flink의 Checkpoints 클래스가 쓰는 앞부분: 매직(int), 형식 판(int), checkpoint 번호(long). 빅엔디언
_MAGIC = 0x4960672D
_HEADER = struct.Struct(">Iiq")
# 1판은 1.2 이전이라 번호 뒤의 꼴이 다르고, 7판부터는 아직 확인하지 않음
_VERSIONS = range(2, 7)


def read_checkpoint_id(path: str) -> int:
    """`_metadata` 파일이나 그 파일이 든 폴더에서 checkpoint 번호를 읽음."""
    if "://" in path and not path.startswith("file://"):
        raise Undecidable(f"원격 savepoint는 직접 읽지 못함: {path}. _metadata를 내려받거나 번호를 적음")
    file = Path(path.removeprefix("file://"))
    if file.is_dir():
        file /= "_metadata"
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
