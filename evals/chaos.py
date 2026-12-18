"""Chaos test: prove that no event is lost and none is counted twice while processes crash.

Needs a real Postgres and Kafka (docker compose up postgres redpanda, or local installs):

    PULSEDB_DATABASE_URL=postgresql+asyncpg://pulsedb:pulsedb@localhost:5432/pulsedb \
    PULSEDB_BROKER_BOOTSTRAP=localhost:9092 python evals/chaos.py --events 5000

What it does:
  1. starts the API, 1 outbox relay and 3 workers as separate processes
  2. sends N events, re-sending 10% of them (like producer retries) and mixing in events
     that fail transiently, fail until replayed, or always fail
  3. while processing runs, SIGKILLs a random worker every ~4 s and restarts it, and
     SIGKILLs the relay once (kill -9: no clean shutdown, no offset commit)
  4. replays the dead-letter queue
  5. checks the invariants in Postgres and writes evals/reports/chaos-report.{json,md}
Exit code 0 only if every invariant holds.
"""

import argparse
import asyncio
import json
import os
import random
import signal
import subprocess
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
BACKEND = ROOT / "backend"
REPORTS = ROOT / "evals" / "reports"
sys.path.insert(0, str(BACKEND))

import httpx  # noqa: E402
from aiokafka.admin import AIOKafkaAdminClient, NewTopic  # noqa: E402

PORT = 8765
API = f"http://127.0.0.1:{PORT}/api/v1"
HEADERS = {"x-api-key": "chaos-key"}


def make_env(topic: str, group: str) -> dict[str, str]:
    env = os.environ.copy()
    env.update(
        PULSEDB_BROKER_TOPIC=topic,
        PULSEDB_DLQ_TOPIC=topic + ".dlq",
        PULSEDB_CONSUMER_GROUP=group,
        PULSEDB_API_KEYS="chaos-key",
        PULSEDB_RATE_PER_SEC="100000",
        PULSEDB_RATE_BURST="100000",
        PULSEDB_FAILURE_INJECTION="true",
        PULSEDB_COMMIT_DELAY_MS="15",  # widen the "DB committed, offset not yet" window
        PULSEDB_RETRY_BASE_SECONDS="0.05",
        PYTHONPATH=str(BACKEND),
    )
    return env


class Fleet:
    """Starts and kills the PulseDB processes."""

    def __init__(self, env: dict[str, str], logdir: Path) -> None:
        self.env, self.logdir = env, logdir
        self.procs: dict[str, subprocess.Popen] = {}
        self.kills = {"worker": 0, "relay": 0}

    def start(self, name: str, *args: str) -> None:
        log = open(self.logdir / f"chaos-{name}.log", "a")  # noqa: SIM115 - lives as long as the process
        self.procs[name] = subprocess.Popen(
            [sys.executable, *args], cwd=BACKEND, env=self.env, stdout=log, stderr=subprocess.STDOUT
        )

    def start_worker(self, name: str) -> None:
        self.start(name, "-m", "app.workers.runner")

    def start_relay(self) -> None:
        self.start("relay", "-m", "app.workers.relay")

    def kill(self, name: str) -> None:
        self.procs[name].send_signal(signal.SIGKILL)
        self.procs[name].wait()
        self.kills["relay" if name == "relay" else "worker"] += 1

    def stop_all(self) -> None:
        for p in self.procs.values():
            if p.poll() is None:
                p.terminate()
        for p in self.procs.values():
            try:
                p.wait(10)
            except subprocess.TimeoutExpired:
                p.kill()


def build_events(n: int, seed: int) -> tuple[list[dict], dict[str, int]]:
    rng = random.Random(seed)
    events: list[dict] = []
    kinds = {"normal": 0, "transient_recovers": 0, "dlq_then_replay": 0, "poison": 0}
    now = datetime.now(timezone.utc).isoformat()
    for i in range(n):
        roll = rng.random()
        payload: dict = {"order_id": f"ord_{i}", "amount": rng.randint(100, 5000)}
        if roll < 0.02:
            payload["_simulate"], kind = "transient:2", "transient_recovers"  # retry fixes it
        elif roll < 0.025:
            payload["_simulate"], kind = "transient:5", "dlq_then_replay"  # 3 tries fail -> DLQ
        elif roll < 0.028:
            payload["_simulate"], kind = "terminal", "poison"  # can never succeed
        else:
            kind = "normal"
        kinds[kind] += 1
        events.append(
            {
                "event_id": f"evt_chaos_{seed}_{i}",
                "event_type": rng.choice(["order.created", "order.paid", "api.request"]),
                "schema_version": 1,
                "producer_id": "chaos",
                "partition_key": f"customer_{rng.randint(0, 499)}",
                "occurred_at": now,
                "payload": payload,
            }
        )
    return events, kinds


async def send_all(events: list[dict], resend_ratio: float, seed: int) -> dict[str, int]:
    """Send every event once, plus re-send some, the way a producer retries after a timeout."""
    rng = random.Random(seed + 1)
    stream = events + [e for e in events if rng.random() < resend_ratio]
    rng.shuffle(stream)
    stats = {"sent": 0, "accepted": 0, "duplicate": 0}
    async with httpx.AsyncClient(timeout=30, headers=HEADERS) as c:
        for i in range(0, len(stream), 50):
            r = await c.post(f"{API}/events/batch", json={"events": stream[i : i + 50]})
            r.raise_for_status()
            for item in r.json()["results"]:
                stats["sent"] += 1
                stats[item["status"]] += 1
    return stats


async def overview() -> dict:
    async with httpx.AsyncClient(timeout=10) as c:
        return (await c.get(f"{API}/analytics/overview")).json()


async def wait_for_api() -> None:
    for _ in range(100):
        try:
            async with httpx.AsyncClient(timeout=2) as c:
                if (await c.get(f"http://127.0.0.1:{PORT}/ready")).status_code == 200:
                    return
        except httpx.HTTPError:
            pass
        await asyncio.sleep(0.2)
    raise RuntimeError("API did not start")


async def chaos_until_settled(
    fleet: Fleet,
    workers: list[str],
    total: int,
    rng: random.Random,
    kills: int,
    kill_relay: bool,
) -> float:
    """Kill a worker every ~4 s (up to `kills` times) and wait until every event is either
    processed or dead-lettered. Each kill forces a Kafka consumer-group rebalance, so the
    surviving workers take over the dead worker's partitions and its un-committed messages."""
    started = time.monotonic()
    relay_killed = not kill_relay
    last_kill = 0.0
    while True:
        o = await overview()
        settled = o["processed"] + o["dead_lettered"]
        busy = o["waiting_in_outbox"] + o["in_kafka"]
        print(
            f"  processed={o['processed']} dlq={o['dead_lettered']} "
            f"outbox={o['waiting_in_outbox']} in_kafka={o['in_kafka']}",
            flush=True,
        )
        if settled >= total and busy == 0:
            return time.monotonic() - started
        if time.monotonic() - started > 600:
            raise TimeoutError("pipeline did not settle in 10 minutes")
        if busy and kills > 0 and time.monotonic() - last_kill > 4:
            kills -= 1
            last_kill = time.monotonic()
            victim = rng.choice(workers)
            fleet.kill(victim)  # kill -9 in the middle of a batch
            fleet.start_worker(victim)
            if not relay_killed and o["waiting_in_outbox"] > 0:
                fleet.kill("relay")
                fleet.start_relay()
                relay_killed = True
        await asyncio.sleep(1)


async def check_invariants(n: int, kinds: dict[str, int]) -> dict:
    from sqlalchemy import func, select

    from app.db.session import Session
    from app.models.entities import (
        AggregateBucket,
        DeadLetterEvent,
        EventRecord,
        ProcessedEvent,
        ProcessingAttempt,
        Projection,
    )

    async def one(q):
        async with Session() as s:
            return (await s.execute(q)).scalar_one()

    expected = n - kinds["poison"]
    found = {
        "unique_events_stored": await one(select(func.count()).select_from(EventRecord)),
        "processed_markers": await one(select(func.count()).select_from(ProcessedEvent)),
        "projections": await one(select(func.count()).select_from(Projection)),
        "aggregate_total": int(
            await one(
                select(func.coalesce(func.sum(AggregateBucket.value), 0)).where(
                    AggregateBucket.window == "1m", AggregateBucket.dimension == "all"
                )
            )
        ),
        "lost_events": await one(
            select(func.count()).where(EventRecord.status.not_in(["processed", "dlq"]))
        ),
        "still_dead_lettered": await one(
            select(func.count()).where(DeadLetterEvent.replay_status != "replayed")
        ),
        "redeliveries_skipped": await one(
            select(func.count()).where(ProcessingAttempt.status == "duplicate_skipped")
        ),
        "failed_attempts": await one(
            select(func.count()).where(ProcessingAttempt.status == "failed")
        ),
        "kafka_publishes": int(
            await one(select(func.coalesce(func.sum(EventRecord.publish_count), 0)))
        ),
    }
    checks = {
        "every accepted event stored exactly once": found["unique_events_stored"] == n,
        "no event lost (all processed or dead-lettered)": found["lost_events"] == 0,
        "each processable event has exactly one effect": found["processed_markers"]
        == found["projections"]
        == expected,
        "aggregates counted each event exactly once": found["aggregate_total"] == expected,
        "only poison events remain in the DLQ": found["still_dead_lettered"] == kinds["poison"],
        "crashes really caused redeliveries": found["redeliveries_skipped"] > 0,
    }
    return {"found": found, "expected_processed": expected, "checks": checks}


async def main(n: int, seed: int, kills: int) -> bool:
    REPORTS.mkdir(parents=True, exist_ok=True)
    topic = f"pulsedb.chaos.{uuid.uuid4().hex[:6]}"
    env = make_env(topic, f"chaos-{uuid.uuid4().hex[:6]}")
    os.environ.update({k: v for k, v in env.items() if k.startswith("PULSEDB_")})

    from app.db.session import engine
    from app.models import entities  # noqa: F401 - registers the tables on Base.metadata
    from app.models.base import Base

    async with engine.begin() as c:  # start from an empty database
        await c.run_sync(Base.metadata.drop_all)
        await c.run_sync(Base.metadata.create_all)
    bootstrap = env.get("PULSEDB_BROKER_BOOTSTRAP", "localhost:9092")
    admin = AIOKafkaAdminClient(bootstrap_servers=bootstrap)
    await admin.start()
    await admin.create_topics([NewTopic(topic, num_partitions=6, replication_factor=1)])
    await admin.close()

    fleet = Fleet(env, REPORTS)
    rng = random.Random(seed)
    workers = ["worker-1", "worker-2", "worker-3"]
    try:
        fleet.start(
            "api", "-m", "uvicorn", "app.main:app", "--port", str(PORT), "--log-level", "warning"
        )
        await wait_for_api()
        fleet.start_relay()
        for w in workers:
            fleet.start_worker(w)

        events, kinds = build_events(n, seed)
        t0 = time.monotonic()
        sent = await send_all(events, resend_ratio=0.10, seed=seed)
        ingest_seconds = time.monotonic() - t0
        print(
            f"sent {sent['sent']} events ({sent['duplicate']} duplicates) in {ingest_seconds:.1f}s"
        )

        settle_seconds = await chaos_until_settled(fleet, workers, n, rng, kills, kill_relay=True)
        async with httpx.AsyncClient(timeout=30, headers=HEADERS) as c:
            dlq = (await c.get(f"{API}/dlq", params={"limit": 200})).json()
            for row in dlq:
                (await c.post(f"{API}/dlq/{row['id']}/replay")).raise_for_status()
        print(f"replayed {len(dlq)} dead-lettered events")
        await asyncio.sleep(1)
        await chaos_until_settled(fleet, workers, n, rng, 2, kill_relay=False)
        await asyncio.sleep(2)
        result = await check_invariants(n, kinds)
    finally:
        fleet.stop_all()

    ok = all(result["checks"].values())
    report = {
        "passed": ok,
        "run_at": datetime.now(timezone.utc).isoformat(),
        "events": n,
        "event_mix": kinds,
        "requests_sent": sent,
        "workers": len(workers),
        "worker_kills_sigkill": fleet.kills["worker"],
        "relay_kills_sigkill": fleet.kills["relay"],
        "dlq_replayed": len(dlq),
        "ingest_seconds": round(ingest_seconds, 2),
        "processing_seconds_under_chaos": round(settle_seconds, 2),
        **result,
    }
    (REPORTS / "chaos-report.json").write_text(json.dumps(report, indent=2))
    lines = [
        f"# PulseDB chaos report: {'PASS' if ok else 'FAIL'}",
        "",
        f"{n} events, {sent['duplicate']} duplicate sends, {fleet.kills['worker']} worker SIGKILLs, "
        f"{fleet.kills['relay']} relay SIGKILL, {len(dlq)} DLQ replays.",
        "",
        "| Check | Result |",
        "|---|---|",
        *[
            f"| {name} | {'PASS' if passed else 'FAIL'} |"
            for name, passed in result["checks"].items()
        ],
        "",
        "| Measured | Value |",
        "|---|---|",
        f"| expected processed (events minus poison) | {result['expected_processed']} |",
        *[f"| {k} | {v} |" for k, v in result["found"].items()],
        f"| processing time under chaos | {report['processing_seconds_under_chaos']} s |",
    ]
    (REPORTS / "chaos-report.md").write_text("\n".join(lines) + "\n")
    print("\n".join(lines))
    return ok


if __name__ == "__main__":
    p = argparse.ArgumentParser()
    p.add_argument("--events", type=int, default=5000)
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--kills", type=int, default=8, help="worker SIGKILLs during the main run")
    args = p.parse_args()
    raise SystemExit(0 if asyncio.run(main(args.events, args.seed, args.kills)) else 1)
