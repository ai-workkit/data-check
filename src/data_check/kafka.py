"""Kafka에 남은 위치와 새로 들어온 입력을 봄. 메시지를 읽어 가거나 위치를 저장하지 않음."""

from __future__ import annotations

import json
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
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


@contextmanager
def _consumer(bootstrap: str, config: Path | None) -> Iterator[Any]:
    try:
        from confluent_kafka import Consumer, KafkaException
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
        yield consumer
    except KafkaException as error:
        raise Undecidable(f"Kafka를 확인하지 못함: {error}") from error
    finally:
        consumer.close()


def check_offsets(bootstrap: str, offsets: Offsets, config: Path | None = None) -> list[str]:
    """다시 읽을 수 없는 까닭. 비어 있으면 모든 위치가 남아 있음."""
    with _consumer(bootstrap, config) as consumer:
        from confluent_kafka import TopicPartition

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


def _partitions(consumer: Any, topic: str) -> list[int]:
    metadata = consumer.list_topics(topic, timeout=15).topics[topic]
    if metadata.error is not None:
        raise Undecidable(f"Kafka 토픽 {topic}을 읽지 못함: {metadata.error}")
    return sorted(metadata.partitions)


def input_between(
    bootstrap: str, topics: Sequence[str], after_ms: int, before_ms: int, config: Path | None = None
) -> list[str]:
    """레코드 시각이 `after_ms`와 `before_ms` 사이인 레코드가 있는 파티션. 시각 색인만 물음."""
    with _consumer(bootstrap, config) as consumer:
        from confluent_kafka import TopicPartition

        def first(topic: str, partition: int, since: int) -> int:
            """`since` 이후 첫 레코드의 위치. 없으면 -1."""
            [found] = consumer.offsets_for_times([TopicPartition(topic, partition, since)], timeout=15)
            if found.error is not None:
                raise Undecidable(f"Kafka {topic}-{partition}의 시각 색인을 읽지 못함: {found.error}")
            return int(found.offset)

        found = []
        for topic in sorted(set(topics)):
            for partition in _partitions(consumer, topic):
                start = first(topic, partition, after_ms)
                if start < 0:
                    continue
                end = first(topic, partition, before_ms)
                if end < 0 or end > start:
                    found.append(f"{topic}-{partition}")
        return found


def input_after(bootstrap: str, offsets: Offsets, config: Path | None = None) -> list[str]:
    """적힌 위치 뒤에 레코드가 더 있는 파티션. 위치 파일에 없는 파티션은 처음부터 셈."""
    with _consumer(bootstrap, config) as consumer:
        from confluent_kafka import TopicPartition

        found = []
        for topic, partitions in sorted(offsets.items()):
            for partition in _partitions(consumer, topic):
                low, high = consumer.get_watermark_offsets(TopicPartition(topic, partition), timeout=15)
                if high > max(low, partitions.get(partition, low)):
                    found.append(f"{topic}-{partition}")
        return found
