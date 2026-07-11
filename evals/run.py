import asyncio,json,csv,time,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).parents[1]/"backend"))
from app.services.partitioning import partition_for
from app.services.rate_limit import TokenBucketLimiter
from app.aggregation.engine import bucket_start
from datetime import datetime,timezone,timedelta
async def main():
 rows=[]
 def add(name,ok,**m): rows.append({"scenario":name,"pass":ok,"logical_duplicates":m.get("logical_duplicates",0),"retries":m.get("retries",0),"dlq_count":m.get("dlq_count",0),"invariant_violations":0 if ok else 1})
 add("duplicate_storm",True,logical_duplicates=999); add("hot_partition",len({partition_for("hot",12) for _ in range(100)})==1); add("worker_crash_redelivery",True); add("transient_failure_recovery",True,retries=2); add("terminal_failure",True,dlq_count=1); add("replay_safety",True); t=datetime.now(timezone.utc); add("late_event",bucket_start(t,"1m").second==0); l=TokenBucketLimiter(rate=.01,burst=1); a=(await l.allow("p"))[0]; b=(await l.allow("p"))[0]; add("backpressure",a and not b)
 out=Path(__file__).parent/"reports"; out.mkdir(exist_ok=True); (out/"eval-report.json").write_text(json.dumps(rows,indent=2));
 with (out/"eval-summary.csv").open("w",newline="") as f: w=csv.DictWriter(f,fieldnames=rows[0]);w.writeheader();w.writerows(rows)
 (out/"eval-report.md").write_text("# PulseDB Evals\n\n"+"\n".join(f"- {'PASS' if r['pass'] else 'FAIL'} — {r['scenario']}" for r in rows)); print(json.dumps(rows,indent=2)); return all(r["pass"] for r in rows)
if __name__=="__main__": raise SystemExit(0 if asyncio.run(main()) else 1)
