from app.services.retry import TerminalError
class HandlerRegistry:
 def __init__(self): self.h={}
 def register(self,t): return lambda f:(self.h.__setitem__(t,f) or f)
 async def handle(self,e):
  f=self.h.get(e.event_type)
  if not f: raise TerminalError(f"unsupported event type {e.event_type}")
  return await f(e)
registry=HandlerRegistry()
@registry.register("order.created")
async def order_created(e): return {"kind":"order","order_id":e.payload.get("order_id"),"amount":e.payload.get("amount",0)}
@registry.register("order.paid")
async def order_paid(e): return {"kind":"payment","status":"paid","amount":e.payload.get("amount",0)}
@registry.register("payment.failed")
async def payment_failed(e): return {"kind":"payment","status":"failed"}
@registry.register("api.request")
async def api_request(e): return {"kind":"api","status":e.payload.get("status",200)}
@registry.register("api.error")
async def api_error(e): return {"kind":"api","status":"error"}
