#!/usr/bin/env python3
"""Run one experiment matrix under a real cgroup cap. Usage: run.py <experiment> [reps]"""
import json, os, subprocess, sys

HOME = os.path.expanduser("~")
DATA = os.environ.get("DFMEM_DATA", f"{HOME}/dfmem/data")
BIN = os.environ.get("DFMEM_BIN", f"{HOME}/dfmem/dfmem")
OUT = os.path.join(os.path.dirname(os.path.abspath(__file__)), "results", os.environ.get("DFMEM_OUT", ""))

def case(dist, query, pool_mb, cap_mb=3500, **opts):
    return dict(dist=dist, query=query, pool_mb=pool_mb, cap_mb=cap_mb, opts=opts)

EXPERIMENTS = {
    # unlimited runs give the reference rows/hash for every (dist, query)
    "reference": [case(d, q, 0) for d in ("uniform", "skew", "distinct")
                  for q in ("groupby", "stragg", "sort", "join")],
    "stragg": [case("uniform", "stragg", mb) for mb in (16, 50, 100, 300)]
              + [case("distinct", "stragg", 16)],
    "sort": [case("uniform", "sort", mb) for mb in (100, 300)]
            + [case("uniform", "sort", 100, partitions=1),
               case("uniform", "sort", 100, fanin=8),
               case("uniform", "sort", 100, **{"datafusion.execution.parquet.schema_force_view_types": "false"}),
               case("uniform", "sort", 100, sort_res=1048576),
               case("uniform", "sort", 100, fanin=8, batch=2048,
                    **{"datafusion.execution.parquet.schema_force_view_types": "false"}),
               case("distinct", "sort", 100)],
    "join": [case("uniform", "join", mb) for mb in (16, 50, 100, 300)]
            + [case("uniform", "join", mb, **{"datafusion.optimizer.prefer_hash_join": "false"})
               for mb in (16, 50, 100)],
    "skew": [case("skew", q, mb) for q in ("groupby", "stragg", "sort", "join") for mb in (16, 100, 300)],
    "concurrency": [case("uniform", q, 300, pool=p, concurrency=n, timeout=600)
                    for q in ("groupby", "sort") for p in ("fair", "greedy") for n in (1, 4, 8)],
    # kernel cap close to the pool: does "within the pool limit" keep the process alive?
    "enforce": [case("uniform", q, mb, cap_mb=mb + 150)
                for q, mb in (("groupby", 100), ("stragg", 16), ("stragg", 100), ("sort", 300), ("join", 100))],
}

TUNED = {"MALLOC_ARENA_MAX": 1, "MALLOC_MMAP_THRESHOLD_": 131072, "MALLOC_TRIM_THRESHOLD_": 131072}

def proto(mode, dist, query, mb, **kw):
    return dict(case(dist, query, mb, **kw), mode=mode)

EXPERIMENTS["proto"] = (
    [proto("proto-agg", "uniform", q, mb) for q in ("groupby", "stragg") for mb in (16, 50, 100)]
    + [proto("proto-agg", "distinct", "stragg", 16)]
    + [proto("proto-agg", "skew", "stragg", mb) for mb in (16, 100, 300)]
    + [proto("proto-join", "uniform", "join", mb) for mb in (16, 50, 100)]
    + [proto("proto-join", "skew", "join", mb) for mb in (16, 100)]
    # same kernel cap as "enforce"
    + [proto("proto-agg", "uniform", "groupby", 100, cap_mb=250), proto("proto-agg", "uniform", "stragg", 16, cap_mb=166),
       proto("proto-join", "uniform", "join", 100, cap_mb=250)])
SHM = {"DFMEM_SPILL": "/dev/shm/dfmem-spill"}  # keep spill off the WSL virtual disk
EXPERIMENTS["alloc"] = [dict(case("uniform", "stragg", mb), env={**SHM, **env})
                        for mb in (16, 100) for env in ({}, TUNED)]
EXPERIMENTS["sortfix"] = [dict(case("uniform", "sort", mb, **o), env=SHM)
                          for mb, o in ((300, {}), (300, {"fanin": 8}), (300, {"fanin": 4}),
                                        (100, {"fanin": 2}), (100, {"partitions": 1}))]
# stock vs prototype on the same files and budgets (run with DFMEM_DATA on a 1/8-scale copy)
PAIRS = ([("uniform", q, mb) for q in ("groupby", "stragg", "join") for mb in (16, 50, 100)]
         + [("distinct", "stragg", 16)]
         + [("skew", q, mb) for q in ("stragg", "join") for mb in (16, 100)])
EXPERIMENTS["small_ref"] = [case(d, q, 0) for d, q in sorted({(d, q) for d, q, _ in PAIRS})]
EXPERIMENTS["small"] = [c for d, q, mb in PAIRS
                        for c in (case(d, q, mb), proto("proto-join" if q == "join" else "proto-agg", d, q, mb))]

# same build side, a probe side the size of the whole table
EXPERIMENTS["joinbig_ref"] = [case("uniform", "joinbig", 0)]
EXPERIMENTS["joinbig"] = [c for mb in (16, 100)
                          for c in (case("uniform", "joinbig", mb), proto("proto-join", "uniform", "joinbig", mb))]
# one and four partitions force many chunks, so the probe file is rescanned many times
EXPERIMENTS["joinbig"] += [proto("proto-join", "uniform", "joinbig", 16, parts=n) for n in (1, 4)]

def run(c):
    env = [f"{k}={v}" for k, v in c.get("env", {}).items()]
    args = ["env", *env, BIN, c.get("mode", "run"), f"{DATA}/{c['dist']}", c["query"], str(c["pool_mb"])]
    args += [f"{k}={v}" for k, v in c["opts"].items()]
    cmd = ["systemd-run", "--user", "--scope", "-q", "-p", f"MemoryMax={c['cap_mb']}M",
           "-p", "MemorySwapMax=0", "timeout", "900"] + args
    p = subprocess.run(cmd, capture_output=True, text=True)
    lines = [l for l in p.stdout.splitlines() if l.startswith("{")]
    if lines:
        return json.loads(lines[-1])
    # no report: the kernel (137/-9), an allocation abort, or a panic ended the process
    status = {137: "oom-killed", -9: "oom-killed", -15: "oom-killed", 143: "oom-killed", 124: "timeout"}.get(p.returncode, "crash")
    return {"status": status, "exit": p.returncode, "error": p.stderr.strip()[-300:]}

def main():
    name, reps = sys.argv[1], int(sys.argv[2]) if len(sys.argv) > 2 else 3
    os.makedirs(OUT, exist_ok=True)
    mb = lambda r, k: round(r.get(k, 0) / 2**20)
    with open(f"{OUT}/{name}.jsonl", "w") as f:
        for c in EXPERIMENTS[name]:
            for rep in range(reps):
                r = {**c, "rep": rep, **run(c)}
                f.write(json.dumps(r) + "\n"); f.flush()
                print(f"{c['dist']:8} {c['query']:7} pool={c['pool_mb']:<4} {c.get('mode', '')} {c['opts']} {'tuned ' if c.get('env') else ''}cap={c['cap_mb']} -> {r['status']:10} "
                      f"{r.get('secs', '-')}s ok={r.get('ok', '-')}/{r.get('of', '-')} rows={r.get('rows', '-')} "
                      f"hash={r.get('hash', '-')} pool_peak={mb(r, 'pool_peak')} heap={mb(r, 'heap_peak')} "
                      f"rss={mb(r, 'rss_peak')} cg={mb(r, 'cgroup_peak')} spills={r.get('spills', '-')} "
                      f"{r.get('error', '')[:260]}", flush=True)

if __name__ == "__main__":
    main()
