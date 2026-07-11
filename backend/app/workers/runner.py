import asyncio
from app.streaming.kafka import KafkaConsumer
from app.schemas.events import EventEnvelope
from app.workers.processor import Processor
async def main():
 c=KafkaConsumer(); await c.start(); p=Processor()
 try:
  async for m in c:
   await p.process(EventEnvelope.model_validate(m["event"])); await c.commit(m)
 finally: await c.stop()
if __name__=="__main__": asyncio.run(main())
