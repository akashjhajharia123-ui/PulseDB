import asyncio
class LiveHub:
 def __init__(self,max_queue=100): self.clients:set[asyncio.Queue]=set(); self.max_queue=max_queue
 def connect(self): q=asyncio.Queue(self.max_queue); self.clients.add(q); return q
 def disconnect(self,q): self.clients.discard(q)
 async def publish(self,msg):
  for q in list(self.clients):
   if q.full(): self.clients.discard(q)
   else: q.put_nowait(msg)
hub=LiveHub()
