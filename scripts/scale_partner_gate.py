"""Scale the existing Foundry-only demo across independent synthetic runs."""
import argparse
import json
from pathlib import Path
from collections import Counter
from time import perf_counter
from benchmark_vs_baseline import OriginalFixture, percentile
from demo_week4 import checked_database, run_foundry, CASES, ADAPTERS

p=argparse.ArgumentParser()
p.add_argument("--dsn",required=True)
p.add_argument("--adapter",choices=ADAPTERS,required=True)
p.add_argument("--trials",type=int,default=25)
p.add_argument("--case",choices=CASES,action="append")
p.add_argument("--out",type=Path,required=True)
args=p.parse_args()
if args.out.exists(): p.error("Output exists")
db=checked_database(args.dsn,fresh=True)
db.install()
started=perf_counter()
runs=[]
with args.out.open("x") as fd:
    for trial in range(1,args.trials+1):
        for case in args.case or CASES:
            with OriginalFixture(args.adapter,case) as fixture:
                row=run_foundry(db,args.adapter,case,fixture,trial)
            row["trial"]=trial
            fd.write(json.dumps(row,allow_nan=False)+"\n")
            fd.flush()
            runs.append(row)
        print(args.adapter,trial,len(runs),flush=True)
local=[x for row in runs for x in row["local_samples_ms"]]
e2e=[row["e2e_ms"] for row in runs]
print(json.dumps(dict(adapter=args.adapter,runs=len(runs),calls=7*len(runs),
    posts=sum(r["posts"] for r in runs),outcomes=dict(Counter(r["final_status"] for r in runs)),
    local_p50_ms=percentile(local,.5),local_p95_ms=percentile(local,.95),
    e2e_p50_ms=percentile(e2e,.5),e2e_p95_ms=percentile(e2e,.95),wall_s=perf_counter()-started)),flush=True)
