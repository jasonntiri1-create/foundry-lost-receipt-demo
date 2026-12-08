"""Local extractor for one redacted MCP write-log format. No network or model calls."""
import argparse
import hashlib
import json
import re
import subprocess
import sys
import tempfile
from pathlib import Path

from .gate_template import SCHEMA, load_case, stable

TRACE_SCHEMA = "foundry.mcp-write-log.v1"
REVIEW_SCHEMA = "foundry.trace-review.v1"


def read_json(path):
    with Path(path).open("rb") as file:
        data = file.read(1_000_001)
    if len(data) > 1_000_000:
        raise ValueError("Input exceeds 1 MB")
    def unique(pairs):
        value = {}
        for k, v in pairs:
            if k in value:
                raise ValueError("Duplicate JSON key")
            value[k] = v
        return value
    def nonfinite(_):
        raise ValueError("Nonfinite JSON number")
    return json.loads(data.decode("utf-8"), object_pairs_hook=unique, parse_constant=nonfinite)


def extract(log):
    if not isinstance(log, dict) or log.get("schema") != TRACE_SCHEMA:
        raise ValueError("Unsupported trace format; expected "+TRACE_SCHEMA)
    events = log.get("events")
    if not isinstance(events, list) or not 1 <= len(events) <= 1000:
        raise ValueError("Expected an events array with 1 to 1000 events")
    if any(not isinstance(e, dict) or type(e.get("seq")) is not int
           or e["seq"] != i for i, e in enumerate(events, 1)):
        raise ValueError("Events must have consecutive seq values starting at 1")
    if any(e.get("kind") not in ("snapshot", "tool_call", "tool_result", "backend_commit") for e in events):
        raise ValueError("Unsupported event kind")
    if any(e.get("source") != {"snapshot":"backend", "backend_commit":"backend",
            "tool_call":"mcp", "tool_result":"mcp"}[e["kind"]] for e in events):
        raise ValueError("Event does not identify the expected source")
    snapshots = [e for e in events if e["kind"] == "snapshot"]
    calls = [e for e in events if e["kind"] == "tool_call"]
    results = [e for e in events if e["kind"] == "tool_result"]
    commits = [e for e in events if e["kind"] == "backend_commit"]
    if len(snapshots) != 1 or snapshots[0]["seq"] != 1 or snapshots[0].get("records") != {}:
        raise ValueError("Missing empty pre-incident backend snapshot; this runner cannot seed existing records")
    if len(calls) != 3 or len(results) != 3 or len(commits) != 2:
        raise ValueError("Missing or ambiguous evidence: expected three writes, three outcomes and two backend commits")
    for c in calls:
        if c.get("method") != "tools/call" or c.get("tool") != "write_record":
            raise ValueError("Only MCP write_record calls are supported")
        if not isinstance(c.get("call_id"), str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,80}", c["call_id"]):
            raise ValueError("Use redacted ASCII call identifiers")
        if not isinstance(c.get("arguments"), dict):
            raise ValueError("Missing call arguments")
    if len({c["call_id"] for c in calls}) != 3:
        raise ValueError("Call IDs must be unique")
    first, retry, later = calls
    a, b = first["arguments"], later["arguments"]
    if set(a) != {"route","id","payload"} or set(b) != set(a):
        raise ValueError("Write arguments must include route, id and payload")
    if stable(a) != stable(retry["arguments"]) or a["route"] != b["route"] or a["id"] == b["id"]:
        raise ValueError("Expected an identical retry and then a distinct write to the same route")
    for i, (call, outcome) in enumerate(zip(calls, results)):
        boundary = calls[i+1]["seq"] if i+1 < len(calls) else len(events)+1
        if not call["seq"] < outcome["seq"] < boundary or call["call_id"] != outcome.get("call_id"):
            raise ValueError("Cannot match each outcome to its call in order")
    for c, outcome, commit in ((first,results[0],commits[0]),(later,results[2],commits[1])):
        if not c["seq"] < commit["seq"] < outcome["seq"] or commit.get("call_id") != c["call_id"] or commit.get("id") != c["arguments"]["id"]:
            raise ValueError("Backend commit is unconfirmed or not correlated to its write")
    if [x.get("outcome") for x in results] != ["response_missing","duplicate_suppressed","committed"]:
        raise ValueError("Outcomes do not establish the supported lost-receipt and deduplicated-retry pattern")
    brief = {"schema":SCHEMA, "incident":"A write committed without a receipt; the worker retried it before a distinct write.",
             "route":a["route"], "original":{"id":a["id"],"payload":a["payload"]},
             "follow_up":{"id":b["id"],"payload":b["payload"]}}
    return {"schema":REVIEW_SCHEMA, "approval_required":True, "trace_sha256": hashlib.sha256(stable(log).encode()).hexdigest(),
            "brief":brief, "evidence":{"initial_state":[1], "route":[first["seq"],later["seq"]],
                "original":[first["seq"],commits[0]["seq"]], "dropped_receipt":[commits[0]["seq"],results[0]["seq"]],
                "blind_duplicate":[retry["seq"],results[1]["seq"]],
                "follow_up":[later["seq"],commits[1]["seq"],results[2]["seq"]]},
            "policy_under_test":"One attempt and one commit per operation; reconcile original before follow-up. This is a test policy, not inferred business policy."}


def save(path, obj):
    with Path(path).open("x", encoding="utf-8") as f:
        json.dump(obj,f,indent=2,allow_nan=False)
        f.write("\n")


def validate_brief(brief, directory):
    path = Path(directory)/"brief.json"
    save(path, brief)
    load_case(path)
    return path


def build(trace, review, out):
    out = Path(out).resolve()
    expected=extract(trace)
    if not isinstance(review,dict) or set(review) != set(expected) or not isinstance(review.get("brief"),dict):
        raise ValueError("Use the extractor review document")
    brief=review["brief"]
    comparable=dict(brief, incident=expected["brief"]["incident"])
    if stable(dict(review,brief=comparable)) != stable(expected):
        raise ValueError("Evidence-bearing fields changed. Correct the source trace and extract again; only the incident description is editable.")
    root=Path(__file__).resolve().parent
    with tempfile.TemporaryDirectory() as tmp:
        path=validate_brief(brief,tmp)
        subprocess.run([sys.executable,str(root/"foundry_template.py"),str(path),"--out",str(out)],
                       check=True, timeout=30, cwd=root)

    cases = {"idle":(2,"lost_ack_not_exercised"),"blind":(1,"duplicate_original_write"),"fixed":(0,None)}
    summary={}
    for mode,(exit_code,reason) in cases.items():
        hashes=[]
        for n in (1,2):
            name=f"control-{mode}-{n}.json"
            r=subprocess.run([sys.executable,"ci_check.py","--report",name,"--",sys.executable,"example_adapter.py",mode],
                             cwd=out, capture_output=True,text=True,timeout=30)
            if r.returncode != exit_code:
                raise ValueError("Control diverged: "+mode)
            result=read_json(out/name)
            if mode=="idle" and result.get("invalid_reason") != reason:
                raise ValueError("Null worker invalid for unexpected reason")
            if mode=="blind" and reason not in result.get("violations",[]):
                raise ValueError("Blind worker failed for unexpected reason")
            if mode=="fixed":
                once={brief["original"]["id"]:1,brief["follow_up"]["id"]:1}
                if result["attempts"] != once or result["commits"] != once:
                    raise ValueError("Fixed worker did not write both records exactly once")
            hashes.append(result["evidence_sha256"])
        if hashes[0] != hashes[1]:
            raise ValueError("Control is not deterministic: "+mode)
        summary[mode]={"verdict":result["verdict"],"evidence_sha256":hashes[0]}
    save(out/"reviewed-evidence.json",review)
    save(out/"controls-verified.json",summary)
    print(json.dumps(summary))


def main():
    p=argparse.ArgumentParser(description=__doc__)
    sub=p.add_subparsers(dest="cmd",required=True)
    sample=sub.add_parser("sample")
    sample.add_argument("--out",required=True)
    e=sub.add_parser("extract")
    e.add_argument("trace")
    e.add_argument("--out",required=True)
    b=sub.add_parser("build")
    b.add_argument("trace")
    b.add_argument("review")
    b.add_argument("--approve",action="store_true",required=True)
    b.add_argument("--out",required=True)
    args=p.parse_args()
    try:
        if args.cmd=="sample":
            save(args.out,read_json(Path(__file__).with_name("synthetic-mcp-trace.json")))
            return
        trace=read_json(args.trace)
        if args.cmd=="extract":
            review=extract(trace)
            with tempfile.TemporaryDirectory() as tmp:
                validate_brief(review["brief"],tmp)
            save(args.out,review)
        else:
            build(trace,read_json(args.review), args.out)
    except (OSError,ValueError,KeyError,RecursionError,subprocess.SubprocessError) as ex:
        p.exit(2,"Cannot proceed: "+str(ex)+"\n")

if __name__=="__main__":
    main()
