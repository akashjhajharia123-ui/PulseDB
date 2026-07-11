import uuid,time
from datetime import datetime,timezone
import httpx
class PulseDBError(Exception): pass
class PulseDBClient:
 def __init__(self,base_url="http://localhost:8000",api_key="demo-key",timeout=5,retries=2): self.c=httpx.Client(base_url=base_url,headers={"x-api-key":api_key},timeout=timeout); self.retries=retries
 def __enter__(self): return self
 def __exit__(self,*a): self.c.close()
 def send_event(self,event_type,partition_key,payload,producer_id="python-sdk",event_id=None,schema_version=1):
  e={"event_id":event_id or "evt_"+uuid.uuid4().hex,"event_type":event_type,"schema_version":schema_version,"producer_id":producer_id,"partition_key":partition_key,"occurred_at":datetime.now(timezone.utc).isoformat(),"payload":payload}
  for i in range(self.retries+1):
   try:
    r=self.c.post("/api/v1/events",json=e); r.raise_for_status(); return r.json()
   except (httpx.TimeoutException,httpx.NetworkError) as x:
    if i==self.retries: raise PulseDBError(str(x)); time.sleep(.1*2**i)
 def send_batch(self,events):
  r=self.c.post("/api/v1/events/batch",json={"events":events});
  if r.is_error: raise PulseDBError(r.text)
  return r.json()
