import json
from aiokafka import AIOKafkaProducer,AIOKafkaConsumer
from app.core.config import settings
class KafkaPublisher:
 def __init__(self): self.p=AIOKafkaProducer(bootstrap_servers=settings.broker_bootstrap,enable_idempotence=True,acks="all")
 async def start(self): await self.p.start()
 async def stop(self): await self.p.stop()
 async def publish(self,event):
  md=await self.p.send_and_wait(settings.broker_topic,json.dumps(event.model_dump(mode="json")).encode(),key=event.partition_key.encode()); return {"partition":md.partition,"offset":md.offset}
 async def publish_batch(self,events): return [await self.publish(e) for e in events]
class KafkaConsumer:
 def __init__(self): self.c=AIOKafkaConsumer(settings.broker_topic,bootstrap_servers=settings.broker_bootstrap,group_id="pulsedb-workers",enable_auto_commit=False,auto_offset_reset="earliest")
 async def start(self): await self.c.start()
 async def stop(self): await self.c.stop()
 def __aiter__(self): return self
 async def __anext__(self):
  m=await self.c.getone(); return {"event":json.loads(m.value),"partition":m.partition,"offset":m.offset,"raw":m}
 async def commit(self,msg): await self.c.commit()
