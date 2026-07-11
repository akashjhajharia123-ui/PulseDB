import asyncio
from app.schemas.events import EventEnvelope
class InMemoryBroker:
 """TEST/DEV ONLY: non-durable and not Kafka-equivalent."""
 def __init__(self): self.q=asyncio.Queue(); self.offset=0
 async def publish(self,event:EventEnvelope):
  m={"event":event.model_dump(mode="json"),"partition":hash(event.partition_key)%12,"offset":self.offset}; self.offset+=1; await self.q.put(m); return m
 async def publish_batch(self,events): return [await self.publish(e) for e in events]
 def __aiter__(self): return self
 async def __anext__(self): return await self.q.get()
 async def commit(self,msg): self.q.task_done()
