"""Local, shared SQLite contention smoke; no network or vendor access."""
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
from hashlib import sha256
import json, math, threading, time
from pathlib import Path
from tempfile import TemporaryDirectory
from foundry_lost_receipt_demo.shadow import SQLiteEvidenceStore
from foundry_lost_receipt_demo.tool import WriteTool
from foundry_lost_receipt_demo.retry_guard import ReconciliationRequired

with TemporaryDirectory(prefix="foundry-shared-") as directory:
    path=str(Path(directory)/"evidence.sqlite")
    with SQLiteEvidenceStore(path) as db: WriteTool(db,lambda: None,guard=True)
    latencies=[]
    totals=Counter()
    for wave in range(20):
        action=f"synthetic-{wave}"
        approved=sha256(action.encode()).hexdigest()
        ready=threading.Barrier(100,timeout=15)
        receiver=[]
        lock=threading.Lock()
        def run(i):
            def write():
                with lock: receiver.append(i)
                raise TimeoutError("synthetic commit then lost response")
            with SQLiteEvidenceStore(path) as store:
                tool=WriteTool(store,write,guard=True)
                ready.wait()
                start=time.perf_counter()
                try:
                    tool.invoke(action,f"attempt-{i}",intent_fingerprint=approved)
                except TimeoutError: result="committed_response_lost"
                except ReconciliationRequired as exc:
                    result="held_storage" if "storage" in exc.reason else "held_unproven"
                else: raise AssertionError("unverified success")
                return result,(time.perf_counter()-start)*1000
        with ThreadPoolExecutor(max_workers=100) as pool:
            batch=list(pool.map(run,range(100)))
        assert len(receiver)==1,receiver
        for result,elapsed in batch:
            totals[result]+=1
            latencies.append(elapsed)
    latencies.sort()
    print(json.dumps(dict(waves=20,workers_per_wave=100,attempts=len(latencies),dest_writes=20,
      extra_writes=0,false_confirms=0,p50_ms=latencies[math.ceil(len(latencies)*.5)-1],
      p95_ms=latencies[math.ceil(len(latencies)*.95)-1],**totals),indent=2))
