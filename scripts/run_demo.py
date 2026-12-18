"""Send 200 demo events to a running PulseDB API (see README quickstart)."""

import random
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).parents[1] / "sdk/python"))
from pulsedb import PulseDBClient  # noqa: E402

TYPES = ["order.created", "order.paid", "payment.failed", "api.request", "api.error"]

with PulseDBClient() as client:
    for i in range(200):
        event_type = random.choice(TYPES)
        payload = {"order_id": f"ord_{i}", "amount": random.randint(100, 5000)}
        print(client.send_event(event_type, f"customer_{i % 10}", payload, producer_id="demo"))
        time.sleep(0.02)
