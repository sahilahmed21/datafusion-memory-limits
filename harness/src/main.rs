//! Run one query under a DataFusion memory pool; print one JSON line comparing
//! what the pool saw, what the heap held and what the cgroup charged.
//!   dfmem gen <dir> <uniform|skew|distinct> <rows>
//!   dfmem run <dir> <query> <pool_mb> [key=value ...]
//!   dfmem proto-agg|proto-join <dir> <query> <pool_mb> [parts=N] [chunk_mb=N]
mod proto;

use std::collections::{HashMap, hash_map::DefaultHasher};
use std::hash::{Hash, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
use std::time::{Duration, Instant};

use datafusion::arrow::array::RecordBatch;
use datafusion::arrow::row::{RowConverter, SortField};
use datafusion::error::Result;
use datafusion::execution::memory_pool::{
    FairSpillPool, GreedyMemoryPool, MemoryConsumer, MemoryDriftTracker, MemoryLimit, MemoryPool,
    MemoryReservation, PeakRecordingPool, TrackConsumersPool, UnboundedMemoryPool,
};
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::physical_plan::{ExecutionPlan, displayable, execute_stream};
use datafusion::prelude::*;
use futures::StreamExt;

static CUR: AtomicUsize = AtomicUsize::new(0);
static PEAK: AtomicUsize = AtomicUsize::new(0);
/// Allocations above this many live bytes are refused (DFMEM_HARD_MB). 0 = off.
static HARD: AtomicUsize = AtomicUsize::new(0);

#[cfg(not(feature = "dhat-heap"))]
mod alloc {
    use super::*;
    use std::alloc::{GlobalAlloc, Layout, System};
    struct Counting;
    fn add(n: usize) {
        let now = CUR.fetch_add(n, Relaxed) + n;
        PEAK.fetch_max(now, Relaxed);
    }
    fn refused(extra: usize) -> bool {
        let hard = HARD.load(Relaxed);
        hard != 0 && CUR.load(Relaxed) + extra > hard
    }
    unsafe impl GlobalAlloc for Counting {
        unsafe fn alloc(&self, l: Layout) -> *mut u8 {
            if refused(l.size()) {
                return std::ptr::null_mut();
            }
            let p = unsafe { System.alloc(l) };
            if !p.is_null() {
                add(l.size());
            }
            p
        }
        unsafe fn alloc_zeroed(&self, l: Layout) -> *mut u8 {
            if refused(l.size()) {
                return std::ptr::null_mut();
            }
            let p = unsafe { System.alloc_zeroed(l) };
            if !p.is_null() {
                add(l.size());
            }
            p
        }
        unsafe fn dealloc(&self, p: *mut u8, l: Layout) {
            unsafe { System.dealloc(p, l) };
            CUR.fetch_sub(l.size(), Relaxed);
        }
        unsafe fn realloc(&self, p: *mut u8, l: Layout, n: usize) -> *mut u8 {
            if n > l.size() && refused(n - l.size()) {
                return std::ptr::null_mut();
            }
            let q = unsafe { System.realloc(p, l, n) };
            if !q.is_null() {
                if n > l.size() {
                    add(n - l.size())
                } else {
                    CUR.fetch_sub(l.size() - n, Relaxed);
                }
            }
            q
        }
    }
    #[global_allocator]
    static A: Counting = Counting;
}

#[cfg(feature = "dhat-heap")]
#[global_allocator]
static A: dhat::Alloc = dhat::Alloc;

/// DFMEM_BT=1: print the call stack of every refused reservation.
#[derive(Debug)]
struct RefusalTrace(Arc<dyn MemoryPool>);

impl std::fmt::Display for RefusalTrace {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

impl MemoryPool for RefusalTrace {
    fn name(&self) -> &str {
        self.0.name()
    }
    fn register(&self, c: &MemoryConsumer) {
        self.0.register(c)
    }
    fn unregister(&self, c: &MemoryConsumer) {
        self.0.unregister(c)
    }
    fn grow(&self, r: &MemoryReservation, n: usize) {
        self.0.grow(r, n)
    }
    fn shrink(&self, r: &MemoryReservation, n: usize) {
        self.0.shrink(r, n)
    }
    fn try_grow(&self, r: &MemoryReservation, n: usize) -> Result<()> {
        self.0.try_grow(r, n).inspect_err(|_| {
            let bt = std::backtrace::Backtrace::force_capture();
            eprintln!(
                "REFUSED {} +{n} held={}\n{bt}",
                r.consumer().name(),
                r.size()
            );
        })
    }
    fn reserved(&self) -> usize {
        self.0.reserved()
    }
    fn memory_limit(&self) -> MemoryLimit {
        self.0.memory_limit()
    }
}

fn sql_for(q: &str) -> &str {
    match q {
        "groupby" => "SELECT key, count(*) c, sum(v) sv FROM t GROUP BY key",
        "stragg" => "SELECT key, length(string_agg(s, ',')) l FROM t GROUP BY key",
        "sort" => "SELECT s, v FROM t ORDER BY s",
        // d is the build (left) side; join reordering is disabled
        "join" => "SELECT d.s, p.v FROM d JOIN p ON d.key = p.key",
        // same build side, the whole table as probe side
        "joinbig" => "SELECT d.s, p.v FROM d JOIN t p ON d.key = p.key",
        other => other,
    }
}

async fn generate(dir: &str, dist: &str, rows: u64) -> Result<()> {
    let ctx = SessionContext::new();
    let distinct = (rows / 4).max(1);
    let key = |i: &str| format!("'key_' || lpad(CAST({i} AS VARCHAR), 24, '0')");
    let k = match dist {
        "uniform" => key(&format!("(i * 7919) % {distinct}")),
        "distinct" => key("i"),
        // 90% of rows share one key
        "skew" => format!(
            "CASE WHEN i % 10 < 9 THEN {} ELSE {} END",
            key("0"),
            key(&format!("(i * 7919) % {distinct}"))
        ),
        _ => panic!("dist"),
    };
    let base = format!("(SELECT value AS i FROM generate_series(0, {}))", rows - 1);
    let s = "md5(CAST(i AS VARCHAR)) || md5(CAST(i + 1 AS VARCHAR))";
    let copy =
        |sql: String, f: &str| format!("COPY ({sql}) TO '{dir}/{f}.parquet' STORED AS PARQUET");
    for q in [
        copy(
            format!("SELECT {k} AS key, i % 1000 AS v, {s} AS s FROM {base}"),
            "t",
        ),
        // join build side: a quarter of the rows, same key distribution
        copy(
            format!("SELECT {k} AS key, {s} AS s FROM {base} WHERE i % 4 = 0"),
            "d",
        ),
        // probe side: 1000 distinct keys, including the skew hot key (0)
        copy(
            format!(
                "SELECT {} AS key, i AS v FROM {base} WHERE i BETWEEN 0 AND 999",
                key("i")
            ),
            "p",
        ),
    ] {
        ctx.sql(&q).await?.collect().await?;
    }
    Ok(())
}

#[derive(Default)]
struct Out {
    rows: usize,
    hash: u64,
    sorted: bool,
    spills: usize,
    spilled: usize,
}

fn spill_metrics(p: &Arc<dyn ExecutionPlan>, out: &mut Out) {
    if let Some(m) = p.metrics() {
        out.spills += m.spill_count().unwrap_or(0);
        out.spilled += m.spilled_bytes().unwrap_or(0);
    }
    for c in p.children() {
        spill_metrics(c, out);
    }
}

async fn one_query(ctx: SessionContext, sql: String, ordered: bool) -> Result<Out> {
    let plan = ctx.sql(&sql).await?.create_physical_plan().await?;
    if std::env::var_os("DFMEM_PLAN").is_some() {
        eprintln!("{}", displayable(plan.as_ref()).indent(true));
    }
    let mut stream = execute_stream(Arc::clone(&plan), ctx.task_ctx())?;
    let fields: Vec<_> = stream
        .schema()
        .fields()
        .iter()
        .map(|f| SortField::new(f.data_type().clone()))
        .collect();
    let all = RowConverter::new(fields.clone())?;
    let first = RowConverter::new(vec![fields[0].clone()])?;
    let mut out = Out {
        sorted: true,
        ..Default::default()
    };
    let mut prev: Vec<u8> = Vec::new();
    let mut err = None;
    while let Some(batch) = stream.next().await {
        let batch = match batch {
            Ok(b) => b,
            Err(e) => {
                err = Some(e);
                break;
            }
        };
        add_rows(&all, &batch, &mut out.hash)?;
        if ordered {
            for row in first.convert_columns(&batch.columns()[..1])?.iter() {
                out.sorted &= prev.as_slice() <= row.as_ref();
                prev.clear();
                prev.extend_from_slice(row.as_ref());
            }
        }
        out.rows += batch.num_rows();
    }
    spill_metrics(&plan, &mut out);
    match err {
        Some(e) => Err(e.context(format!(
            "after {} spills / {} bytes",
            out.spills, out.spilled
        ))),
        None => Ok(out),
    }
}

/// Order-independent: the wrapping sum of one hash per row.
fn add_rows(conv: &RowConverter, batch: &RecordBatch, sum: &mut u64) -> Result<()> {
    for row in conv.convert_columns(batch.columns())?.iter() {
        let mut h = DefaultHasher::new();
        row.as_ref().hash(&mut h);
        *sum = sum.wrapping_add(h.finish());
    }
    Ok(())
}

fn hash_batch(batch: &RecordBatch, acc: &mut (usize, u64)) -> Result<()> {
    let fields = batch
        .schema()
        .fields()
        .iter()
        .map(|f| SortField::new(f.data_type().clone()))
        .collect();
    add_rows(&RowConverter::new(fields)?, batch, &mut acc.1)?;
    acc.0 += batch.num_rows();
    Ok(())
}

/// Peak resident set of this process (kB in /proc, returned as bytes).
fn rss_peak() -> usize {
    std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|s| {
            s.lines()
                .find(|l| l.starts_with("VmHWM:"))?
                .split_whitespace()
                .nth(1)?
                .parse::<usize>()
                .ok()
        })
        .map_or(0, |kb| kb * 1024)
}

fn cgroup_peak() -> usize {
    let rel = std::fs::read_to_string("/proc/self/cgroup").unwrap_or_default();
    let rel = rel.trim().rsplit("::").next().unwrap_or("");
    std::fs::read_to_string(format!("/sys/fs/cgroup{rel}/memory.peak"))
        .ok()
        .and_then(|s| s.trim().parse().ok())
        .unwrap_or(0)
}

#[tokio::main]
async fn main() -> Result<()> {
    let a: Vec<String> = std::env::args().collect();
    if a[1] == "gen" {
        return generate(&a[2], &a[3], a[4].parse().unwrap()).await;
    }
    if a[1].starts_with("proto-") {
        return proto::run(&a[1], &a[2..]).await;
    }
    #[cfg(feature = "dhat-heap")]
    let profiler = dhat::Profiler::new_heap();

    let (dir, q, mb) = (&a[2], a[3].as_str(), a[4].parse::<usize>().unwrap());
    let opt: HashMap<&str, &str> = a[5..].iter().map(|s| s.split_once('=').unwrap()).collect();
    let num = |k: &str, d: usize| opt.get(k).map_or(d, |v| v.parse().unwrap());

    let limit = mb * 1024 * 1024;
    if let Ok(h) = std::env::var("DFMEM_HARD_MB") {
        HARD.store(h.parse::<usize>().unwrap() * 1024 * 1024, Relaxed);
    }
    let top = std::num::NonZeroUsize::new(5).unwrap();
    let inner: Arc<dyn MemoryPool> = match (mb, opt.get("pool").copied().unwrap_or("fair")) {
        (0, _) => Arc::new(UnboundedMemoryPool::default()),
        (_, "greedy") => Arc::new(TrackConsumersPool::new(GreedyMemoryPool::new(limit), top)),
        _ => Arc::new(TrackConsumersPool::new(FairSpillPool::new(limit), top)),
    };
    let inner: Arc<dyn MemoryPool> = match std::env::var_os("DFMEM_BT") {
        Some(_) => Arc::new(RefusalTrace(inner)),
        None => inner,
    };
    let tracker = Arc::new(MemoryDriftTracker::new(Arc::new(|| CUR.load(Relaxed))));
    let pool =
        Arc::new(PeakRecordingPool::new(inner).with_drift_tracker(Arc::clone(&tracker), "q"));
    let spill_dir = std::env::var("DFMEM_SPILL").unwrap_or_else(|_| format!("{dir}/spill"));
    std::fs::create_dir_all(&spill_dir)?;
    let mut builder = RuntimeEnvBuilder::new()
        .with_memory_pool(pool.clone())
        .with_temp_file_path(spill_dir);
    if let Some(n) = opt.get("fanin") {
        builder = builder.with_max_spill_merge_fan_in(n.parse().unwrap());
    }
    let rt = builder.build_arc()?;

    let mut cfg = SessionConfig::new()
        .with_target_partitions(num("partitions", 2))
        .with_batch_size(num("batch", 8192));
    let o = cfg.options_mut();
    o.optimizer.join_reordering = false;
    o.execution.sort_spill_reservation_bytes =
        num("sort_res", o.execution.sort_spill_reservation_bytes);
    o.execution.sort_in_place_threshold_bytes =
        num("in_place", o.execution.sort_in_place_threshold_bytes);
    // any other DataFusion option, e.g. datafusion.optimizer.prefer_hash_join=false
    for (k, v) in opt.iter().filter(|(k, _)| k.starts_with("datafusion.")) {
        o.set(k, v)?;
    }
    let ctx = SessionContext::new_with_config_rt(cfg, rt);
    for t in ["t", "d", "p"] {
        ctx.register_parquet(t, &format!("{dir}/{t}.parquet"), Default::default())
            .await?;
    }

    let sql = sql_for(q).to_string();
    let n = num("concurrency", 1);
    let start = Instant::now();
    let tasks: Vec<_> = (0..n)
        .map(|_| tokio::spawn(one_query(ctx.clone(), sql.clone(), q == "sort")))
        .collect();
    let joined = tokio::time::timeout(
        Duration::from_secs(num("timeout", 300) as u64),
        futures::future::join_all(tasks),
    )
    .await;

    let (mut ok, mut errors, mut first) = (0, Vec::new(), None);
    let status = match joined {
        Err(_) => "timeout",
        Ok(results) => {
            for r in results {
                match r.expect("query task panicked") {
                    Ok(o) => {
                        ok += 1;
                        first.get_or_insert(o);
                    }
                    Err(e) => errors.push(e.to_string()),
                }
            }
            if errors.is_empty() { "ok" } else { "error" }
        }
    };
    let secs = start.elapsed().as_secs_f64();
    #[cfg(feature = "dhat-heap")]
    {
        let s = dhat::HeapStats::get();
        CUR.store(s.curr_bytes, Relaxed);
        PEAK.store(s.max_bytes, Relaxed);
        drop(profiler); // writes dhat-heap.json
    }
    let o = first.unwrap_or_default();
    let drift = tracker.peak_drift();
    let json_str = |s: &str| {
        format!(
            "\"{}\"",
            s.replace('\\', "\\\\")
                .replace('"', "'")
                .replace('\n', " | ")
        )
    };
    println!(
        "{{\"status\":\"{status}\",\"secs\":{secs:.2},\"ok\":{ok},\"of\":{n},\"rows\":{},\"hash\":\"{:x}\",\"sorted\":{},\"spills\":{},\"spilled\":{},\"pool_peak\":{},\"heap_peak\":{},\"drift\":{},\"drift_reserved\":{},\"drift_consumer\":{},\"cgroup_peak\":{},\"rss_peak\":{},\"error\":{}}}",
        o.rows,
        o.hash,
        o.sorted,
        o.spills,
        o.spilled,
        pool.peak_reserved(),
        PEAK.load(Relaxed),
        drift.as_ref().map_or(0, |d| d.drift),
        drift.as_ref().map_or(0, |d| d.reserved),
        json_str(drift.as_ref().map_or("", |d| &d.consumer)),
        cgroup_peak(),
        rss_peak(),
        json_str(errors.first().map_or("", |s| s)),
    );
    Ok(())
}
