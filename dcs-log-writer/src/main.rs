mod api;
mod config;
mod deadletter;
mod mapping;
mod pipeline;
mod state;

use anyhow::{ensure, Context, Result};
use serde_json::json;
use std::{
    net::SocketAddr,
    sync::{atomic::Ordering, Arc},
};
use tokio::sync::{mpsc, oneshot};

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "dcs_log_writer=info".into()),
        )
        .init();
    let args: Vec<String> = std::env::args().collect();
    if args.get(1).map(String::as_str) == Some("healthcheck") {
        use tokio::io::{AsyncBufReadExt, AsyncWriteExt};
        let mut address: SocketAddr = std::env::var("HTTP_BIND")
            .unwrap_or("127.0.0.1:8080".into())
            .parse()?;
        if address.ip().is_unspecified() {
            address.set_ip(if address.is_ipv4() {
                std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST)
            } else {
                std::net::IpAddr::V6(std::net::Ipv6Addr::LOCALHOST)
            });
        }
        tokio::time::timeout(std::time::Duration::from_secs(3), async {
            let mut stream = tokio::net::TcpStream::connect(address).await?;
            stream
                .write_all(
                    b"GET /health/ready HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n",
                )
                .await?;
            let mut line = String::new();
            tokio::io::BufReader::new(stream)
                .read_line(&mut line)
                .await?;
            ensure!(
                line.starts_with("HTTP/1.1 200"),
                "service not ready: {}",
                line.trim()
            );
            Ok::<_, anyhow::Error>(())
        })
        .await??;
        return Ok(());
    }
    let path = config::config_path();
    let doc = config::load_or_create(&path)?;
    match args.get(1).map(String::as_str) {
        Some("validate") => {
            println!("Configuration revision {} is valid", doc.revision);
            return Ok(());
        }
        Some("publish") => {
            let run = args
                .get(2)
                .context("usage: publish <run-id> [count=12] [type=demo.transaction.v1]")?;
            let count = args
                .get(3)
                .map(|s| s.parse::<usize>())
                .transpose()?
                .unwrap_or(12);
            ensure!((1..=1000).contains(&count), "count must be 1..1000");
            let kind = args
                .get(4)
                .map(String::as_str)
                .unwrap_or("demo.transaction.v1");
            let messages = (0..count)
                .map(|i| {
                    let mut m = mapping::sample(kind, i % 3 == 0);
                    if kind == "demo.transaction.v1" {
                        m["event_id"] = json!(format!("{run}-{i:04}"));
                    } else {
                        m["transactionId"] = json!(format!("{run}-{i:04}"));
                    }
                    m
                })
                .collect();
            let deliveries = pipeline::publish(&doc.runtime, messages).await?;
            println!(
                "{}",
                serde_json::to_string_pretty(
                    &json!({"published":deliveries.len(),"deliveries":deliveries})
                )?
            );
            return Ok(());
        }
        None | Some("serve") | Some("consume") => {}
        Some(other) => anyhow::bail!("unknown command {other}; use serve, publish, validate"),
    }
    let bind: SocketAddr = std::env::var("HTTP_BIND")
        .unwrap_or("127.0.0.1:8080".into())
        .parse()?;
    let token = std::env::var("API_TOKEN").ok().filter(|s| !s.is_empty());
    ensure!(
        bind.ip().is_loopback() || token.as_ref().is_some_and(|t| t.len() >= 24),
        "non-loopback HTTP_BIND requires API_TOKEN with at least 24 characters"
    );
    let (restart_tx, mut restart_rx) = mpsc::channel::<oneshot::Sender<Result<(), String>>>(1);
    let state = state::State::new(doc, path, restart_tx, token)?;
    let listener = tokio::net::TcpListener::bind(bind).await?;
    let (http_stop_tx, http_stop_rx) = oneshot::channel::<()>();
    let router = api::router(state.clone());
    let http = tokio::spawn(async move {
        axum::serve(listener, router)
            .with_graceful_shutdown(async {
                let _ = http_stop_rx.await;
            })
            .await
    });
    state.event(
        "HTTP",
        "INFO",
        format!("PulseBridge console and API listening on http://{bind}"),
    );
    let mut pipeline = pipeline::Pipeline::start(state.clone()).await?;
    loop {
        tokio::select! {
            _=shutdown_signal()=>break,
            restart=restart_rx.recv()=>{
                let Some(reply)=restart else{break};
                state.event("LIFECYCLE","INFO","Controlled restart requested; draining old pipeline");
                let drain=pipeline.finish(state.clone()).await;
                if let Err(e)=drain {state.event("LIFECYCLE","WARN",format!("Restart after bounded drain: {e}"));}
                let saved=state.saved.lock().await.clone();
                *state.active.write().unwrap()=Arc::new(saved.compile()?);
                {let mut details=state.details.lock().unwrap();details.consumers.clear();details.lag.clear();
                    details.high_offsets.clear();
                    details.committed_offsets.clear();
                    details.assignments.clear();}
                state.metrics.raw_depth.store(0,Ordering::Relaxed);state.metrics.batch_depth.store(0,Ordering::Relaxed);state.metrics.current_batch_rows.store(0,Ordering::Relaxed);
                pipeline=pipeline::Pipeline::start(state.clone()).await?;
                state.restarting.store(false,Ordering::SeqCst);
                let _=reply.send(Ok(()));
            }
        }
    }
    state.event("LIFECYCLE", "INFO", "Termination requested");
    let result = pipeline.finish(state.clone()).await;
    let _ = http_stop_tx.send(());
    http.await??;
    result
}
async fn shutdown_signal() {
    #[cfg(unix)]
    {
        let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
            .expect("SIGTERM handler");
        tokio::select! {_=tokio::signal::ctrl_c()=>{},_=term.recv()=>{}}
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}
