"""Business logic per event type. A handler returns the projection (business effect) to store."""

from collections.abc import Awaitable, Callable
from typing import Any

from app.schemas.events import EventEnvelope
from app.services.retry import TerminalError

Handler = Callable[[EventEnvelope], Awaitable[dict[str, Any]]]


class HandlerRegistry:
    def __init__(self) -> None:
        self.handlers: dict[str, Handler] = {}

    def register(self, event_type: str) -> Callable[[Handler], Handler]:
        def wrap(fn: Handler) -> Handler:
            self.handlers[event_type] = fn
            return fn

        return wrap

    async def handle(self, event: EventEnvelope) -> dict[str, Any]:
        fn = self.handlers.get(event.event_type)
        if fn is None:
            raise TerminalError(f"no handler for event type {event.event_type}")
        return await fn(event)


registry = HandlerRegistry()


@registry.register("order.created")
async def order_created(e: EventEnvelope) -> dict[str, Any]:
    return {
        "kind": "order",
        "order_id": e.payload.get("order_id"),
        "amount": e.payload.get("amount", 0),
    }


@registry.register("order.paid")
async def order_paid(e: EventEnvelope) -> dict[str, Any]:
    return {"kind": "payment", "status": "paid", "amount": e.payload.get("amount", 0)}


@registry.register("payment.failed")
async def payment_failed(e: EventEnvelope) -> dict[str, Any]:
    return {"kind": "payment", "status": "failed"}


@registry.register("api.request")
async def api_request(e: EventEnvelope) -> dict[str, Any]:
    return {"kind": "api", "status": e.payload.get("status", 200)}


@registry.register("api.error")
async def api_error(e: EventEnvelope) -> dict[str, Any]:
    return {"kind": "api", "status": "error"}
