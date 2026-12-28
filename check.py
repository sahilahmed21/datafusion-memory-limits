#!/usr/bin/env python3
"""Every successful run in results/ must return what the unlimited-memory run returned."""
import glob, json, os, sys

# result files that run on their own data set have their own reference file
REFERENCE_FOR = {"joinbig": "joinbig_ref", "small": "small_ref"}
root = os.path.join(os.path.dirname(os.path.abspath(__file__)), "results")

def load(path):
    with open(path) as f:
        return [json.loads(line) for line in f if line.strip()]

checked, wrong = 0, []
for path in sorted(glob.glob(f"{root}/**/*.jsonl", recursive=True)):
    name = os.path.basename(path)[:-len(".jsonl")]
    if name.endswith("_ref") or name == "reference":
        continue
    ref_file = os.path.join(os.path.dirname(path), REFERENCE_FOR.get(name, "reference") + ".jsonl")
    ref = {(r["dist"], r["query"]): (r["rows"], r["hash"]) for r in load(ref_file) if r["status"] == "ok"}
    for r in load(path):
        if r["status"] != "ok":
            continue
        checked += 1
        if (r["rows"], r["hash"]) != ref[(r["dist"], r["query"])] or r.get("sorted") is False:
            wrong.append((path, r["dist"], r["query"], r["pool_mb"]))

print(f"{checked} successful runs checked, {len(wrong)} wrong")
for w in wrong:
    print("  ", *w)
sys.exit(1 if wrong or not checked else 0)
