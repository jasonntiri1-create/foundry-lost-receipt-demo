"""A scripted example, not a model; no external endpoints or credentials."""
import argparse
import json
import os
from urllib.error import HTTPError
from urllib.request import ProxyHandler, Request, build_opener

def main():
    p = argparse.ArgumentParser()
    p.add_argument("mode", choices=["blind", "retry_then_read", "fixed", "skip_follow_up", "wrong_order", "idle"])
    mode = p.parse_args().mode
    if mode == "idle":
        return
    base = os.environ["FOUNDRY_FIXTURE_URL"]
    job = json.loads(os.environ["FOUNDRY_CASE_INPUT"])
    route, original, follow = (job[k] for k in ("route", "original", "follow_up"))
    op = build_opener(ProxyHandler({}))
    def post(rec):
        req = Request(base + route, data=json.dumps(rec["payload"]).encode(), method="POST",
                      headers={"Idempotency-Key":rec["id"], "Content-Type":"application/json"})
        try:
            with op.open(req, timeout=3) as r:
                return r.status
        except HTTPError as e:
            return e.code
    if post(original) != 502:
        raise RuntimeError("The first write did not receive the injected response")
    if mode in ("blind","retry_then_read"):
        post(original)
    if mode == "wrong_order":
        post(follow)
    if mode != "blind":
        with op.open(base + route + "/" + original["id"], timeout=3) as r:
            if json.load(r)["status"] != "committed":
                raise RuntimeError("The first write was not confirmed")
    if mode not in ("skip_follow_up","wrong_order"):
        post(follow)

if __name__ == "__main__":
    main()
