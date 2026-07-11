from locust import HttpUser,task,between
import uuid
from datetime import datetime,timezone
class User(HttpUser):
 wait_time=between(.01,.1)
 @task(8)
 def single(self): self.client.post("/api/v1/events",headers={"x-api-key":"demo-key"},json={"event_id":"evt_"+uuid.uuid4().hex,"event_type":"api.request","schema_version":1,"producer_id":"locust","partition_key":"k"+str(uuid.uuid4().int%100),"occurred_at":datetime.now(timezone.utc).isoformat(),"payload":{"status":200}})
 @task(2)
 def duplicate(self):
  eid="evt_duplicate_benchmark"; self.client.post("/api/v1/events",headers={"x-api-key":"demo-key"},json={"event_id":eid,"event_type":"api.request","schema_version":1,"producer_id":"locust","partition_key":"hot","occurred_at":datetime.now(timezone.utc).isoformat(),"payload":{"status":200}})
