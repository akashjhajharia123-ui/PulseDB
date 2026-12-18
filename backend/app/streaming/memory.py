"""In-memory broker for unit tests only (not durable, single process).

It copies the one Kafka behaviour the tests care about: messages after the last committed
offset are delivered again after a "crash" (see `crash()`).
"""

import asyncio
from typing import Any

from app.services.partitioning import partition_for
from app.streaming.base import Message


class InMemoryBroker:
    def __init__(self, partitions: int = 3) -> None:
        self.partitions = partitions
        self.logs: dict[tuple[str, int], list[Message]] = {}

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def publish(self, topic: str, key: str, value: dict[str, Any]) -> tuple[int, int]:
        p = partition_for(key, self.partitions)
        log = self.logs.setdefault((topic, p), [])
        log.append(Message(topic, p, len(log), key, value))
        return p, len(log) - 1

    def consumer(self, topic: str) -> "InMemoryConsumer":
        return InMemoryConsumer(self, topic)

    def messages(self, topic: str) -> list[Message]:
        return [m for (t, _), log in self.logs.items() if t == topic for m in log]


class InMemoryConsumer:
    def __init__(self, broker: InMemoryBroker, topic: str) -> None:
        self.broker = broker
        self.topic = topic
        self.committed: dict[int, int] = {}
        self.position: dict[int, int] = {}

    async def start(self) -> None:
        return None

    async def stop(self) -> None:
        return None

    async def poll(self, timeout_ms: int = 0, max_records: int = 100) -> list[Message]:
        out: list[Message] = []
        for (topic, p), log in self.broker.logs.items():
            if topic != self.topic:
                continue
            pos = self.position.get(p, self.committed.get(p, 0))
            batch = log[pos : pos + max_records - len(out)]
            out.extend(batch)
            self.position[p] = pos + len(batch)
        if not out:
            await asyncio.sleep(timeout_ms / 1000)
        return out

    async def commit(self, msg: Message) -> None:
        self.committed[msg.partition] = msg.offset + 1

    async def lag(self) -> int:
        return sum(
            len(log) - self.committed.get(p, 0)
            for (t, p), log in self.broker.logs.items()
            if t == self.topic
        )

    def crash(self) -> None:
        """Forget un-committed progress, like a worker killed before committing offsets."""
        self.position = {}
