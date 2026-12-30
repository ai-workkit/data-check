"""savepoint에 적힌 Kafka 위치의 데이터가 아직 남아 있는지 봄. 읽기만 함."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from data_check.errors import Undecidable

Offsets = dict[str, dict[int, int]]


def read_offsets(path: str) -> Offsets:
    """`{"토픽": {"파티션": 다음에 읽을 위치}}` 꼴의 JSON을 읽음."""
    try:
        raw = json.loads(Path(path).read_text())
        offsets = {
            str(topic): {int(partition): offset for partition, offset in partitions.items()}
            for topic, partitions in raw.items()
        }
    except (OSError, ValueError, AttributeError) as error:
        raise Undecidable(f"Kafka 위치 파일을 읽지 못함: {path} ({error})") from error
    values = [offset for partitions in offsets.values() for offset in partitions.values()]
    if not values:
        raise Undecidable(f"Kafka 위치 파일에 파티션이 없음: {path}")
    if any(type(value) is not int or value < 0 for value in values):
        raise Undecidable(f"Kafka 위치는 0 이상의 정수여야 함: {path}")
    return offsets


def _read_config(path: Path | None) -> dict[str, Any]:
    if path is None:
        return {}
    try:
        config = json.loads(path.read_text())
    except (OSError, ValueError) as error:
        # 비밀번호가 든 파일이라 내용은 옮기지 않음
        raise Undecidable(f"Kafka 설정 파일을 읽지 못함: {path} ({type(error).__name__})") from None
    if not isinstance(config, dict):
        raise Undecidable(f"Kafka 설정 파일은 이름과 값의 묶음이어야 함: {path}")
    return config


def check_offsets(bootstrap: str, offsets: Offsets, config: Path | None = None) -> list[str]:
    """다시 읽을 수 없는 까닭. 비어 있으면 모든 위치가 남아 있음."""
    try:
        from confluent_kafka import Consumer, KafkaException, TopicPartition
    except ImportError as error:
        raise Undecidable("Kafka를 확인하려면 kafka 추가 기능을 설치해야 함") from error
    consumer: Any = Consumer(
        {
            "group.id": "data-check",
            **_read_config(config),
            "bootstrap.servers": bootstrap,
            "enable.auto.commit": False,
        }
    )
    try:
        problems = []
        for topic, partitions in sorted(offsets.items()):
            metadata = consumer.list_topics(topic, timeout=15).topics[topic]
            if metadata.error is not None:
                raise Undecidable(f"Kafka 토픽 {topic}을 읽지 못함: {metadata.error}")
            if added := sorted(set(metadata.partitions) - set(partitions)):
                problems.append(
                    f"{topic}: 위치 파일에 없는 파티션 {added}. 파일이 빠졌거나 나중에 늘어난 파티션"
                )
            for partition, offset in sorted(partitions.items()):
                if partition not in metadata.partitions:
                    problems.append(f"{topic}-{partition}: 파티션이 없음")
                    continue
                low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=15)
                if offset < low:
                    problems.append(f"{topic}-{partition}: {offset}부터 {low - 1}까지 이미 지워짐")
                elif offset > high:
                    problems.append(
                        f"{topic}-{partition}: 위치 {offset}이 끝({high})보다 뒤. 토픽을 다시 만든 듯함"
                    )
        return problems
    except KafkaException as error:
        raise Undecidable(f"Kafka를 확인하지 못함: {error}") from error
    finally:
        consumer.close()
