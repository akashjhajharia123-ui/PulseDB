import time
import asyncio
class TokenBucketLimiter:
 def __init__(self,rate=50.0,burst=100): self.rate=rate; self.burst=burst; self.state={}; self.lock=asyncio.Lock()
 async def allow(self,key):
  async with self.lock:
   now=time.monotonic(); tokens,last=self.state.get(key,(self.burst,now)); tokens=min(self.burst,tokens+(now-last)*self.rate)
   ok=tokens>=1; self.state[key]=(tokens-1 if ok else tokens,now); return ok,max(0,(1-tokens)/self.rate if not ok else 0)
