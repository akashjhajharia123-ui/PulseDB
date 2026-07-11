import random,uuid,time
from datetime import datetime,timezone
from pathlib import Path
import sys
sys.path.insert(0,str(Path(__file__).parents[1]/"sdk/python"))
from pulsedb import PulseDBClient
T=["order.created","order.paid","payment.failed","api.request","api.error"]
with PulseDBClient() as c:
 for i in range(100):
  t=random.choice(T); p={"demo":True,"order_id":f"ord_{i}","amount":random.randint(100,5000),"status":500 if t=="api.error" else 200}; print(c.send_event(t,f"demo_customer_{i%10}",p,producer_id="demo-generator")); time.sleep(.03)
