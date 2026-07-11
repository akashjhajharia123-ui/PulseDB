from datetime import datetime,timezone,timedelta
def bucket_start(ts:datetime,window:str)->datetime:
 ts=ts.astimezone(timezone.utc); sec={"1m":60,"5m":300,"1h":3600}[window]; epoch=int(ts.timestamp()); return datetime.fromtimestamp(epoch-epoch%sec,tz=timezone.utc)
def is_too_late(occurred:datetime,now:datetime,max_lateness=timedelta(minutes=10)): return occurred < now-max_lateness
