//! cdcell: CDC from celld Durable Objects to Iceberg.

use cdcell::batch::cell::{ObjectCellSource, ObjectSnapshots};
use cdcell::batch::config::BatchConfig;
use cdcell::batch::run::{run_once, RunIo};
use cdcell::batch::state::State;
use cdcell::broker::jetstream::JetStream;
use cdcell::lake::rest::RestLake;
use cdcell::source::Store;
use cdcell::{emit, iceberg_out, run};

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use std::collections::HashMap;
use std::path::PathBuf;

use anyhow::{bail, Context, Result};
use cdcell_core::schema::is_internal;
use cdcell_core::Decoder;

fn now_us() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_micros() as i64
}

/// Streams a captured fixture (one cell's L0 files, design M1 fixture
/// format) through decode → emit → Iceberg, one snapshot per table.
async fn selftest_fixture(dir: PathBuf, uri: &str, warehouse: &str, script: &str) -> Result<()> {
    let meta: serde_json::Value =
        serde_json::from_str(&std::fs::read_to_string(dir.join("dump.json"))?)?;
    let cell = meta["cell"].as_str().context("fixture cell")?.to_string();
    let class = cell.split(':').next().unwrap().to_string();
    let mut files: Vec<PathBuf> = std::fs::read_dir(&dir)?
        .map(|e| e.unwrap().path())
        .filter(|p| p.extension().is_some_and(|x| x == "ltx"))
        .collect();
    files.sort();

    let mut dec = Decoder::new();
    let mut by_table: HashMap<String, Vec<iceberg_out::OutRow>> = HashMap::new();
    let mut infos = HashMap::new();
    for f in &files {
        let unit = cdcell_core::ltx::decode_file(&std::fs::read(f)?)?;
        let epoch: u64 = f.file_name().unwrap().to_string_lossy()[1..5].parse()?;
        let changes = dec.apply(unit.pages, unit.commit)?;
        for t in dec.tables() {
            infos.insert(t.name.clone(), t.clone());
        }
        let rows: Vec<_> = changes
            .rows
            .into_iter()
            .filter(|c| !is_internal(&c.table))
            .collect();
        let ctx = emit::Ctx {
            cell: &cell,
            epoch,
            txid: unit.max_txid,
            capture_ms: unit.timestamp_ms,
            now_us: now_us(),
            kind: emit::Kind::Streamed,
        };
        for (table, row) in emit::rows(&ctx, &|t| dec.table_info(t).cloned(), &rows) {
            by_table.entry(table).or_default().push(row);
        }
    }
    let sink = iceberg_out::Sink::connect(uri, warehouse).await?;
    let ns = vec![
        "cdcell".to_string(),
        iceberg_out::ident(script),
        iceberg_out::ident(&class),
    ];
    for (table, rows) in &by_table {
        let info = &infos[table];
        let ident = sink
            .ensure_table(
                &ns,
                &iceberg_out::ident(table),
                iceberg_out::change_schema(info)?,
                HashMap::from([("cdcell.original-name".into(), table.clone())]),
            )
            .await?;
        let mut rows = rows.clone();
        sink.evolve(&ident, &mut rows).await?;
        sink.append(
            &ident,
            &rows,
            HashMap::from([("cdcell.batch".into(), "1".into())]),
        )
        .await?;
        println!("{}: appended {} events", ident, rows.len());
    }
    Ok(())
}

fn init_logs() {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()),
        )
        .init();
}

/// The Worker script: `CDCELL_SCRIPT`, else `deploy/current.json` in the
/// celld bucket.
async fn script_name(configured: Option<&str>, src: &Store) -> Result<String> {
    if let Some(s) = configured {
        return Ok(s.to_string());
    }
    let body = src
        .get("deploy/current.json")
        .await?
        .context("deploy/current.json missing in the celld bucket; set CDCELL_SCRIPT")?;
    let v: serde_json::Value = serde_json::from_slice(&body)?;
    Ok(v["script_name"]
        .as_str()
        .context("deploy/current.json: no script_name")?
        .to_string())
}

/// `cdcell run`: the batch runner (docs/batch-design.md §3.1). With
/// `--once`, one run; else a run every `CDCELL_RUN_INTERVAL`. SIGTERM or
/// Ctrl-C stops at the next batch boundary (the lease is released). A
/// failed run exits non-zero.
async fn batch_run(once: bool) -> Result<()> {
    let cfg = BatchConfig::from_env()?;
    if let Some(addr) = &cfg.metrics_addr {
        cdcell::metrics::serve(addr).await?;
    }
    let source = cfg.source.store()?;
    let script = script_name(cfg.script.as_deref(), &source).await?;
    let state = State::new(cfg.state_store()?);
    let cells = ObjectCellSource::new(source.object_store(), source.prefix());
    let snaps = ObjectSnapshots::from_store(state.store().clone());
    let lake = RestLake::connect(&cfg.lake).await?;
    let broker = JetStream::connect(&cfg.broker).await?;
    let mut settings = cfg.run.clone();
    settings.script = script.clone();

    let stop = Arc::new(AtomicBool::new(false));
    let wake = Arc::new(tokio::sync::Notify::new());
    {
        let (stop, wake) = (stop.clone(), wake.clone());
        tokio::spawn(async move {
            let mut term =
                tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                    .expect("SIGTERM handler");
            tokio::select! {
                _ = term.recv() => {}
                _ = tokio::signal::ctrl_c() => {}
            }
            tracing::info!("stop requested: finishing at the next batch boundary");
            stop.store(true, Ordering::SeqCst);
            wake.notify_waiters();
        });
    }
    tracing::info!(%script, p = settings.p, interval = ?cfg.interval, once, "cdcell batch runner");
    loop {
        let io = RunIo {
            state: &state,
            source: &cells,
            snapshots: &snaps,
            lake: &lake,
            broker: &broker,
            stop: Some(&stop),
        };
        let started = std::time::Instant::now();
        let r = run_once(&settings, io).await.context("cdcell run failed")?;
        let seqs: Vec<u64> = r.committed().map(|b| b.seq).collect();
        tracing::info!(
            took_ms = started.elapsed().as_millis() as u64,
            notes = r.notes,
            committed = ?seqs,
            rolled_forward = ?r.rolled_forward,
            blocked_by = ?r.blocked_by,
            "run done"
        );
        if once || stop.load(Ordering::SeqCst) {
            return Ok(());
        }
        tokio::select! {
            _ = tokio::time::sleep(cfg.interval) => {}
            _ = wake.notified() => {}
        }
        if stop.load(Ordering::SeqCst) {
            return Ok(());
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let flag = |name: &str, default: &str| -> String {
        args.iter()
            .position(|a| a == name)
            .and_then(|i| args.get(i + 1))
            .cloned()
            .unwrap_or_else(|| default.to_string())
    };
    match args.get(1).map(String::as_str) {
        Some("selftest-fixture") => {
            let dir = PathBuf::from(args.get(2).context("fixture dir")?);
            selftest_fixture(dir, &flag("--catalog", "http://lakekeeper:8181/catalog"), &flag("--warehouse", "cdc"), &flag("--script", "shop")).await
        }
        Some("maintain") => {
            // design §9: expire snapshots of every cdcell table
            let sink = iceberg_out::Sink::connect(&flag("--catalog", "http://lakekeeper:8181/catalog"), &flag("--warehouse", "cdc")).await?;
            let retain: usize = flag("--retain-last", "100").parse()?;
            let older_s: i64 = flag("--older-than-s", &(7 * 24 * 3600).to_string()).parse()?;
            let cutoff = now_us() / 1000 - older_s * 1000;
            for t in sink.tables_under(&["cdcell".to_string()]).await? {
                let (b, a) = sink.maintain(&t, retain, cutoff).await?;
                println!("{t}: snapshots {b} -> {a}");
            }
            Ok(())
        }
        Some("run") => {
            init_logs();
            batch_run(args.iter().any(|a| a == "--once")).await
        }
        Some("stream") => {
            // The rev-5 streaming runner, until PR 10 removes it.
            init_logs();
            run::run(run::Config::from_env()).await
        }
        _ => bail!("usage: cdcell run [--once] | cdcell stream | cdcell maintain [--retain-last N] [--older-than-s S] | cdcell selftest-fixture DIR [--catalog URI] [--warehouse W] [--script S]"),
    }
}
