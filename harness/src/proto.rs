//! Prototypes for bounded-memory operators, built outside DataFusion on purpose:
//! partition to disk first, then let the stock operator work on one piece at a time.
//!   dfmem proto-agg  <dir> <groupby|stragg> <pool_mb> [parts=N]
//!   dfmem proto-join <dir> join <pool_mb> [parts=N] [chunk_mb=N]
use std::fs::File;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::io::{BufReader, BufWriter};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Instant;

use datafusion::arrow::array::{AsArray, RecordBatch, UInt32Array};
use datafusion::arrow::compute::{cast, take_record_batch};
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::arrow::ipc::reader::FileReader;
use datafusion::arrow::ipc::writer::FileWriter;
use datafusion::error::Result;
use datafusion::execution::memory_pool::{FairSpillPool, MemoryPool, PeakRecordingPool};
use datafusion::execution::runtime_env::{RuntimeEnv, RuntimeEnvBuilder};
use datafusion::physical_plan::execute_stream;
use datafusion::prelude::*;
use futures::StreamExt;

type Writer = FileWriter<BufWriter<File>>;

fn writer(path: &str, schema: &SchemaRef) -> Result<Writer> {
    Ok(FileWriter::try_new(
        BufWriter::new(File::create(path)?),
        schema,
    )?)
}

fn config() -> SessionConfig {
    let mut cfg = SessionConfig::new().with_target_partitions(1);
    let o = cfg.options_mut();
    o.optimizer.join_reordering = false;
    // view arrays share data buffers, so every partition slice would carry the whole parent
    o.execution.parquet.schema_force_view_types = false;
    cfg
}

/// Stream `table` once and split it by hash(key) into `parts` IPC files.
/// Holds one input batch at a time.
async fn partition(dir: &str, table: &str, out: &str, parts: usize) -> Result<()> {
    let ctx = SessionContext::new_with_config(config());
    ctx.register_parquet(table, &format!("{dir}/{table}.parquet"), Default::default())
        .await?;
    let mut stream = ctx.table(table).await?.execute_stream().await?;
    // A view array's slice still carries every parent data buffer into the IPC file
    // (~parts times the data), so write plain Utf8 whatever the scan produced.
    let fields: Vec<_> = stream
        .schema()
        .fields()
        .iter()
        .map(|f| match f.data_type() {
            DataType::Utf8View => Field::new(f.name(), DataType::Utf8, f.is_nullable()),
            _ => f.as_ref().clone(),
        })
        .collect();
    let schema: SchemaRef = Arc::new(Schema::new(fields));
    let mut files = (0..parts)
        .map(|p| writer(&format!("{out}/{table}{p}.arrow"), &schema))
        .collect::<Result<Vec<_>>>()?;
    while let Some(batch) = stream.next().await {
        let batch = batch?;
        let columns = batch
            .columns()
            .iter()
            .zip(schema.fields())
            .map(|(c, f)| cast(c, f.data_type()))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        let batch = RecordBatch::try_new(Arc::clone(&schema), columns)?;
        let keys = cast(
            batch.column_by_name("key").expect("key column"),
            &DataType::Utf8View,
        )?;
        let mut rows: Vec<Vec<u32>> = vec![Vec::new(); parts];
        for (i, k) in keys.as_string_view().iter().enumerate() {
            let mut h = DefaultHasher::new();
            k.hash(&mut h);
            rows[h.finish() as usize % parts].push(i as u32);
        }
        for (p, idx) in rows.into_iter().enumerate() {
            if !idx.is_empty() {
                files[p].write(&take_record_batch(&batch, &UInt32Array::from(idx))?)?;
            }
        }
    }
    for mut f in files {
        f.finish()?;
    }
    Ok(())
}

/// Run `sql` over the given IPC files under `runtime`, folding rows into (count, hash).
async fn query(
    runtime: &Arc<RuntimeEnv>,
    tables: &[(&str, &str)],
    sql: &str,
    acc: &mut (usize, u64),
) -> Result<()> {
    let ctx = SessionContext::new_with_config_rt(config(), Arc::clone(runtime));
    for (name, path) in tables {
        ctx.register_arrow(*name, *path, Default::default()).await?;
    }
    let plan = ctx.sql(sql).await?.create_physical_plan().await?;
    let mut stream = execute_stream(plan, ctx.task_ctx())?;
    while let Some(batch) = stream.next().await {
        crate::hash_batch(&batch?, acc)?;
    }
    Ok(())
}

/// Join one build partition in chunks of at most `chunk` bytes against its probe partition.
/// Only valid for inner joins: each build row is seen exactly once, so the union is the result.
async fn join_chunked(
    runtime: &Arc<RuntimeEnv>,
    build: &str,
    probe: &str,
    chunk: usize,
    acc: &mut (usize, u64),
) -> Result<usize> {
    let reader = FileReader::try_new(BufReader::new(File::open(build)?), None)?;
    let schema = reader.schema();
    let piece = format!("{build}.chunk.arrow");
    let (mut out, mut bytes, mut chunks): (Option<Writer>, usize, usize) = (None, 0, 0);
    let mut reader = reader.peekable();
    while let Some(batch) = reader.next() {
        let batch: RecordBatch = batch?;
        bytes += batch.get_array_memory_size();
        if out.is_none() {
            out = Some(writer(&piece, &schema)?);
        }
        out.as_mut().unwrap().write(&batch)?;
        if bytes >= chunk || reader.peek().is_none() {
            out.take().unwrap().finish()?;
            query(
                runtime,
                &[("d", &piece), ("p", probe)],
                crate::sql_for("join"),
                acc,
            )
            .await?;
            (bytes, chunks) = (0, chunks + 1);
        }
    }
    Ok(chunks)
}

pub async fn run(mode: &str, args: &[String]) -> Result<()> {
    let (dir, q, mb) = (
        &args[0],
        args[1].as_str(),
        args[2].parse::<usize>().unwrap(),
    );
    let opt = |name: &str, default: usize| {
        args[3..]
            .iter()
            .find_map(|a| a.strip_prefix(&format!("{name}=")))
            .map_or(default, |v| v.parse().unwrap())
    };
    let parts = opt("parts", 64);
    let chunk = opt("chunk_mb", (mb / 4).max(1)) * 1024 * 1024;
    let out = format!("{dir}/proto-{}", std::process::id());
    std::fs::create_dir_all(&out)?;

    let inner: Arc<dyn MemoryPool> = Arc::new(FairSpillPool::new(mb * 1024 * 1024));
    let pool = Arc::new(PeakRecordingPool::new(inner));
    let runtime = RuntimeEnvBuilder::new()
        .with_memory_pool(pool.clone())
        .with_temp_file_path(&out)
        .build_arc()?;

    let start = Instant::now();
    let mut acc = (0usize, 0u64);
    let mut chunks = 0;
    let result: Result<()> = async {
        if mode == "proto-agg" {
            partition(dir, "t", &out, parts).await?;
            for p in 0..parts {
                let file = format!("{out}/t{p}.arrow");
                query(&runtime, &[("t", &file)], crate::sql_for(q), &mut acc).await?;
                std::fs::remove_file(file)?;
            }
        } else {
            partition(dir, "d", &out, parts).await?;
            let probe_table = if q == "joinbig" { "t" } else { "p" };
            partition(dir, probe_table, &out, parts).await?;
            for p in 0..parts {
                let (d, probe) = (
                    format!("{out}/d{p}.arrow"),
                    format!("{out}/{probe_table}{p}.arrow"),
                );
                chunks += join_chunked(&runtime, &d, &probe, chunk, &mut acc).await?;
            }
        }
        Ok(())
    }
    .await;
    let secs = start.elapsed().as_secs_f64();
    std::fs::remove_dir_all(&out)?; // only the per-process directory created above
    let status = if result.is_ok() { "ok" } else { "error" };
    let error = result
        .err()
        .map(|e| e.to_string().replace('"', "'").replace('\n', " | "))
        .unwrap_or_default();
    println!(
        "{{\"status\":\"{status}\",\"secs\":{secs:.2},\"ok\":{},\"of\":1,\"rows\":{},\"hash\":\"{:x}\",\"parts\":{parts},\"chunks\":{chunks},\"pool_peak\":{},\"heap_peak\":{},\"cgroup_peak\":{},\"rss_peak\":{},\"error\":\"{error}\"}}",
        (status == "ok") as u8,
        acc.0,
        acc.1,
        pool.peak_reserved(),
        crate::PEAK.load(Relaxed),
        crate::cgroup_peak(),
        crate::rss_peak(),
    );
    Ok(())
}
