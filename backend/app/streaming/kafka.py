"""Kafka adapter (works with Apache Kafka and Redpanda)."""

import json
from typing import Any

from aiokafka import AIOKafkaConsumer, AIOKafkaProducer, TopicPartition
from aiokafka.structs import OffsetAndMetadata

from app.core.config import settings
from app.streaming.base import Message


class KafkaPublisher:
    def __init__(self, bootstrap: str | None = None) -> None:
        # acks="all" + idempotence: the broker confirms only after every in-sync replica has
        # the record, and producer retries cannot create duplicates inside Kafka.
        self.producer = AIOKafkaProducer(
            bootstrap_servers=bootstrap or settings.broker_bootstrap,
            enable_idempotence=True,
            acks="all",
        )

    async def start(self) -> None:
        await self.producer.start()

    async def stop(self) -> None:
        await self.producer.stop()

    async def publish(self, topic: str, key: str, value: dict[str, Any]) -> tuple[int, int]:
        md = await self.producer.send_and_wait(topic, json.dumps(value).encode(), key=key.encode())
        return md.partition, md.offset


class KafkaConsumer:
    def __init__(self, topic: str | None = None, group: str | None = None) -> None:
        # Auto-commit is OFF: an offset is committed only after its effects are in Postgres.
        self.consumer = AIOKafkaConsumer(
            topic or settings.broker_topic,
            bootstrap_servers=settings.broker_bootstrap,
            group_id=group or settings.consumer_group,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            # Notice a dead worker within ~6 s instead of the 10 s default.
            session_timeout_ms=6000,
            heartbeat_interval_ms=2000,
        )

    async def start(self) -> None:
        await self.consumer.start()

    async def stop(self) -> None:
        await self.consumer.stop()

    async def poll(self, timeout_ms: int = 500, max_records: int = 100) -> list[Message]:
        batches = await self.consumer.getmany(timeout_ms=timeout_ms, max_records=max_records)
        out: list[Message] = []
        for tp, records in batches.items():
            for r in records:
                out.append(
                    Message(
                        topic=tp.topic,
                        partition=tp.partition,
                        offset=r.offset,
                        key=r.key.decode() if r.key else None,
                        value=json.loads(r.value),
                    )
                )
        return out

    async def commit(self, msg: Message) -> None:
        # The committed offset is the NEXT message to read, hence +1.
        tp = TopicPartition(msg.topic, msg.partition)
        await self.consumer.commit({tp: OffsetAndMetadata(msg.offset + 1, "")})

    async def lag(self) -> int:
        assigned = self.consumer.assignment()
        if not assigned:
            return 0
        ends = await self.consumer.end_offsets(list(assigned))
        total = 0
        for tp in assigned:
            total += max(0, ends[tp] - await self.consumer.position(tp))
        return total
