#!/usr/bin/env python3
"""Run 56.0.0 and main back to back, interleaved, so disk drift hits both equally."""
import json, os
import run

CASES = [run.case("uniform", "stragg", 100), run.case("uniform", "sort", 100, partitions=1),
         run.case("distinct", "stragg", 16)]

with open(os.path.join(run.OUT, "ab.jsonl"), "w") as f:
    for c in CASES:
        for rep in range(3):
            for version, binary in (("56.0.0", "dfmem"), ("main", "dfmem-main")):
                run.BIN = os.path.expanduser(f"~/dfmem/{binary}")
                r = {**c, "rep": rep, "version": version, **run.run(c)}
                f.write(json.dumps(r) + "\n")
                f.flush()
                print(c["dist"], c["query"], version, r["status"], r.get("secs"), flush=True)
