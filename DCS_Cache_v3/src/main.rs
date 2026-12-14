use clap::{CommandFactory, FromArgMatches, Parser};
use dcs_cache_service::{
    api::{AppState, router},
    runtime::{Runtime, RuntimeOptions},
    sql::SqlAuthority,
};
use sha2::Digest;
use std::{net::SocketAddr, path::PathBuf};
#[cfg(any(windows, test))]
mod service_status;

#[derive(Parser)]
#[command(
    version,
    about = "DCS Cache: immutable mmap snapshots, SQL authority, REST and embedded administration"
)]
struct Options {
    #[arg(long, env = "DCS_LISTEN", default_value = "127.0.0.1:7196")]
    listen: SocketAddr,
    #[arg(long, env = "DCS_DATA_DIR", default_value = "data")]
    data_dir: PathBuf,
    #[arg(long, env = "DCS_SNAPSHOT_ROOT", default_value = "snapshots")]
    snapshot_root: PathBuf,
    #[arg(long, env = "DCS_ADMIN_TOKEN", hide_env_values = true)]
    admin_token: Option<String>,
    #[arg(long, env = "DCS_NODE_ID", default_value = "cache-local")]
    node_id: String,
    #[arg(long, env = "DCS_CLUSTER_NAME", default_value = "DCS-CACHE-LOCAL")]
    cluster_name: String,
    #[arg(long, env = "DCS_ADVERTISE_URL")]
    advertise_url: Option<String>,
    #[arg(long, env = "DCS_PEERS", value_delimiter = ',')]
    peers: Vec<String>,
    #[arg(long, env = "DCS_REFRESH_SECONDS", default_value_t = 300)]
    refresh_seconds: u64,
    #[arg(long, env = "DCS_RETENTION_SECONDS", default_value_t = 300)]
    retention_seconds: u64,
    #[arg(long, env = "DCS_MIN_FREE_BYTES", default_value_t = 134217728)]
    min_free_bytes: u64,
    #[arg(long, env = "DCS_AUTH_FILE")]
    auth_file: Option<PathBuf>,
    #[arg(long, env = "DCS_TLS_CERT")]
    tls_cert: Option<PathBuf>,
    #[arg(long, env = "DCS_TLS_KEY")]
    tls_key: Option<PathBuf>,
    #[arg(long, env = "DCS_BEHIND_TLS_PROXY")]
    behind_tls_proxy: bool,
    #[arg(long)]
    healthcheck: bool,
    #[arg(long)]
    windows_service: bool,
    #[arg(long,conflicts_with_all=["healthcheck","windows_service"])]
    validate_config: bool,
    #[arg(long)]
    require_absolute_paths: bool,
    #[arg(long, env = "DCS_SECRET_FILE", hide_env_values = true)]
    secrets_file: Option<PathBuf>,
    #[arg(long, env = "DCS_CONFIG_FILE")]
    config_file: Option<PathBuf>,
    #[arg(skip)]
    profile: dcs_cache_service::config::ServiceConfig,
}
fn parse_options() -> Result<Options, clap::Error> {
    let arguments = std::env::args_os().collect::<Vec<_>>();
    if arguments.iter().any(|argument| {
        matches!(
            argument.to_str(),
            Some("--help" | "-h" | "--version" | "-V")
        )
    }) {
        return Options::try_parse_from(arguments);
    }
    let mut path = std::env::var_os("DCS_CONFIG_FILE").map(PathBuf::from);
    let mut at = 1;
    while at < arguments.len() {
        if arguments[at] == "--config-file" {
            at += 1;
            let Some(value) = arguments.get(at) else {
                return Err(clap::Error::raw(
                    clap::error::ErrorKind::InvalidValue,
                    "config-file requires a path",
                ));
            };
            path = Some(PathBuf::from(value));
        } else if let Some(value) = arguments[at]
            .to_str()
            .and_then(|value| value.strip_prefix("--config-file="))
        {
            path = Some(value.into());
        }
        at += 1;
    }
    let profile = dcs_cache_service::config::ServiceConfig::load(path.as_deref())
        .map_err(|error| clap::Error::raw(clap::error::ErrorKind::InvalidValue, error))?;
    let mut command = Options::command();
    if profile.ignore_environment {
        command = command.mut_args(|argument| argument.env(None::<&str>));
    }
    let matches = command.try_get_matches_from(arguments)?;
    let mut options = Options::from_arg_matches(&matches)?;
    macro_rules! apply{
        ($($field:ident),*)=>{$(
            if matches.value_source(stringify!($field)).is_none_or(|source|source==clap::parser::ValueSource::DefaultValue){
                if let Some(value)=profile.$field.clone(){options.$field=value;}
            }
        )*};
    }
    macro_rules! optional{
        ($($field:ident),*)=>{$(
            if matches.value_source(stringify!($field)).is_none_or(|source|source==clap::parser::ValueSource::DefaultValue){
                if let Some(value)=profile.$field.clone(){options.$field=Some(value);}
            }
        )*};
    }
    apply!(
        listen,
        data_dir,
        snapshot_root,
        node_id,
        cluster_name,
        peers,
        refresh_seconds,
        retention_seconds,
        min_free_bytes,
        behind_tls_proxy
    );
    optional!(secrets_file, advertise_url, auth_file, tls_cert, tls_key);
    options.config_file = path;
    options.profile = profile;
    Ok(options)
}
fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| "info,tiberius=off".into()),
        )
        .init();
    #[cfg(windows)]
    if std::env::args().any(|a| a == "--windows-service") {
        return windows_host::start().map_err(Into::into);
    }
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(run(
            parse_options().unwrap_or_else(|error| error.exit()),
            None,
        ))
}
async fn run(
    mut o: Options,
    stop: Option<tokio::sync::oneshot::Receiver<()>>,
) -> Result<(), Box<dyn std::error::Error>> {
    if o.tls_cert.is_some() != o.tls_key.is_some() {
        return Err("TLS certificate and private key must be configured together".into());
    }
    let ignore_environment = o.profile.ignore_environment;
    let env = |name: &str| {
        if ignore_environment {
            None
        } else {
            std::env::var(name).ok()
        }
    };
    if (o.require_absolute_paths || o.windows_service)
        && o.secrets_file
            .as_ref()
            .is_some_and(|path| !path.is_absolute())
    {
        return Err("protected secret path must be absolute".into());
    }
    let secrets = dcs_cache_service::secrets::load(o.secrets_file.as_deref())?;
    o.admin_token = o.admin_token.or(secrets.admin_token);
    let reader = env("DCS_READER_TOKEN").or(secrets.reader_token);
    let writer = env("DCS_WRITER_TOKEN").or(secrets.writer_token);
    let replication = env("DCS_REPLICATION_TOKEN")
        .or(secrets.replication_token)
        .or_else(|| o.admin_token.clone());
    let sql_connection = env("DCS_SQL_CONNECTION").or(secrets.sql_connection);
    if o.healthcheck {
        let mut builder = reqwest::Client::builder();
        if let Some(cert) = &o.tls_cert {
            builder = builder
                .add_root_certificate(reqwest::Certificate::from_pem(&std::fs::read(cert)?)?);
        }
        let client = builder.build()?;
        let mut request = client
            .get(format!(
                "{}/health/ready",
                o.advertise_url
                    .clone()
                    .unwrap_or_else(|| format!(
                        "{}://127.0.0.1:{}",
                        if o.tls_cert.is_some() {
                            "https"
                        } else {
                            "http"
                        },
                        o.listen.port()
                    ))
                    .trim_end_matches('/')
            ))
            .timeout(std::time::Duration::from_secs(3));
        if let Some(token) = reader.as_ref().or(o.admin_token.as_ref()) {
            request = request.bearer_auth(token);
        }
        request.send().await?.error_for_status()?;
        return Ok(());
    }
    if o.admin_token
        .as_ref()
        .is_some_and(|t| t.trim().is_empty() || t.len() > 4096 || t.chars().any(char::is_control))
    {
        return Err("admin token has invalid length or control characters".into());
    }
    if [&reader, &writer, &replication].iter().any(|t| {
        t.as_ref().is_some_and(|v| {
            v.trim().is_empty() || v.len() > 4096 || v.chars().any(char::is_control)
        })
    }) {
        return Err("configured bearer tokens have invalid length or control characters".into());
    }
    let mut access_rules: Vec<dcs_cache_service::security::AccessRule> =
        if let Some(path) = &o.auth_file {
            serde_json::from_reader(std::fs::File::open(path)?)?
        } else {
            Vec::new()
        };
    let mut hashes = std::collections::HashSet::new();
    for rule in &mut access_rules {
        rule.token_sha256 = rule.token_sha256.to_ascii_lowercase();
        if rule.subject.is_empty()
            || rule.subject.encode_utf16().count() > 200
            || hex::decode(&rule.token_sha256)
                .map(|h| h.len() != 32)
                .unwrap_or(true)
            || !hashes.insert(rule.token_sha256.clone())
            || rule.roles.is_empty()
            || rule.roles.iter().any(|r| {
                !matches!(
                    r.as_str(),
                    "reader" | "dataset_writer" | "administrator" | "replication"
                )
            })
            || rule.datasets.is_empty()
            || rule
                .datasets
                .iter()
                .any(|id| dcs_cache_service::contracts::dataset(*id).is_none())
        {
            return Err("invalid access-rule identity, hash, roles or datasets".into());
        }
    }
    if !o.listen.ip().is_loopback() && reader.is_none() && access_rules.is_empty() {
        return Err("non-loopback listeners require reader authentication; use TLS or a protected TLS reverse proxy".into());
    }
    if !o.listen.ip().is_loopback() && o.tls_cert.is_none() && !o.behind_tls_proxy {
        return Err(
            "non-loopback HTTP requires --behind-tls-proxy or native TLS certificates".into(),
        );
    }
    let url = o.advertise_url.unwrap_or_else(|| {
        format!(
            "{}://127.0.0.1:{}",
            if o.tls_cert.is_some() {
                "https"
            } else {
                "http"
            },
            o.listen.port()
        )
    });
    let policy: dcs_cache_service::policy::RuntimePolicy = env("DCS_RUNTIME_POLICY")
        .map(|s| serde_json::from_str(&s))
        .transpose()?
        .or_else(|| o.profile.runtime_policy.clone())
        .unwrap_or_default();
    policy.validate()?;
    let sql = sql_connection
        .map(|connection| -> Result<_, String> {
            SqlAuthority::validate_connection(&connection)?;
            Ok(SqlAuthority::new_with_policy(
                connection,
                o.cluster_name.clone(),
                o.node_id.clone(),
                url.clone(),
                policy.clone(),
            ))
        })
        .transpose()?;
    let runtime_options = RuntimeOptions {
        policy,
        snapshot_root: o.snapshot_root,
        sql,
        refresh_seconds: o.refresh_seconds,
        peers: o.peers,
        replication_token: replication,
        reader_token: reader,
        writer_token: writer,
        min_free_bytes: o.min_free_bytes,
        retention_seconds: o.retention_seconds.max(60),
        access_rules,
        refresh_policy: env("DCS_REFRESH_POLICY")
            .map(|s| serde_json::from_str(&s))
            .transpose()?
            .or_else(|| o.profile.refresh_policy.clone())
            .unwrap_or_default(),
        max_inflight: env("DCS_MAX_INFLIGHT")
            .map(|s| s.parse())
            .transpose()?
            .or(o.profile.max_inflight)
            .unwrap_or(256),
        request_timeout_seconds: env("DCS_REQUEST_TIMEOUT_SECONDS")
            .map(|s| s.parse())
            .transpose()?
            .or(o.profile.request_timeout_seconds)
            .unwrap_or(30),
        max_build_memory_bytes: env("DCS_MAX_BUILD_MEMORY_BYTES")
            .map(|s| s.parse())
            .transpose()?
            .or(o.profile.max_build_memory_bytes)
            .unwrap_or(2147483648),
        min_records: env("DCS_MIN_RECORDS")
            .map(|s| serde_json::from_str(&s))
            .transpose()?
            .or_else(|| o.profile.min_records.clone())
            .unwrap_or_else(|| [(1, 1)].into_iter().collect()),
        max_drop_fraction: env("DCS_MAX_DROP_FRACTION")
            .map(|s| s.parse())
            .transpose()?
            .or(o.profile.max_drop_fraction)
            .unwrap_or(0.5),
        duplicate_policy: env("DCS_DUPLICATE_POLICY")
            .map(|s| serde_json::from_str(&s))
            .transpose()?
            .or_else(|| o.profile.duplicate_policy.clone())
            .unwrap_or_default(),
    };
    Runtime::validate_options(&runtime_options)?;
    let mut paths = vec![("snapshot root", runtime_options.snapshot_root.as_path())];
    if runtime_options.sql.is_none() {
        paths.push(("data directory", o.data_dir.as_path()));
    }
    for (name, path) in [
        ("authentication file", o.auth_file.as_deref()),
        ("TLS certificate", o.tls_cert.as_deref()),
        ("TLS private key", o.tls_key.as_deref()),
        ("protected secrets", o.secrets_file.as_deref()),
        ("service profile", o.config_file.as_deref()),
    ] {
        if let Some(path) = path {
            paths.push((name, path));
        }
    }
    let paths_absolute = paths.iter().all(|(_, path)| path.is_absolute());
    if (o.require_absolute_paths || o.windows_service) && !paths_absolute {
        return Err("Windows service configuration requires absolute data/snapshot/authentication/TLS paths".into());
    }
    if o.validate_config {
        if runtime_options.snapshot_root.exists() && !runtime_options.snapshot_root.is_dir() {
            return Err("snapshot root is not a directory".into());
        }
        if let (Some(cert), Some(key)) = (&o.tls_cert, &o.tls_key) {
            let _ = rustls::crypto::ring::default_provider().install_default();
            axum_server::tls_rustls::RustlsConfig::from_pem_file(cert, key)
                .await
                .map_err(|_| "TLS certificate/private key validation failed")?;
        }
        println!(
            "{}",
            serde_json::json!({"configuration_valid":true,"validation_scope":"offline-current-identity",
            "listen":o.listen.to_string(),"node_id":o.node_id,"cluster_name":o.cluster_name,
            "sql_configured":runtime_options.sql.is_some(),"tls_configured":o.tls_cert.is_some(),"paths_absolute":paths_absolute,
            "admin_token_configured":o.admin_token.is_some(),
            "secret_file_configured":o.secrets_file.is_some(),
            "config_file_configured":o.config_file.is_some(),"ignore_environment":ignore_environment,
            "snapshot_root":runtime_options.snapshot_root,"data_dir":o.data_dir,
            "contract_sha256":hex::encode(sha2::Sha256::digest(include_bytes!("../contracts/datasets.json"))),
            "datasets":dcs_cache_service::contracts::DATASETS,
            "reader_token_configured":runtime_options.reader_token.is_some(),"writer_token_configured":runtime_options.writer_token.is_some(),
            "replication_token_configured":runtime_options.replication_token.is_some(),"auth_rules":runtime_options.access_rules.len(),
            "peer_count":runtime_options.peers.len(),"runtime_policy":runtime_options.policy,
            "source_content_validated":false,"sql_connectivity_validated":false,"service_account_permissions_validated":false})
        );
        return Ok(());
    }
    let runtime = Runtime::open(runtime_options, None)?;
    let state = AppState::configured(o.data_dir, o.admin_token, runtime).await?;
    state.start_workers();
    if let (Some(cert), Some(key)) = (o.tls_cert, o.tls_key) {
        let _ = rustls::crypto::ring::default_provider().install_default();
        let config = axum_server::tls_rustls::RustlsConfig::from_pem_file(&cert, &key).await?;
        let reload = config.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(60));
            interval.tick().await;
            loop {
                interval.tick().await;
                if reload.reload_from_pem_file(&cert, &key).await.is_err() {
                    tracing::warn!("TLS rotation failed; retained previous certificate");
                }
            }
        });
        let handle = axum_server::Handle::new();
        let signal = handle.clone();
        tokio::spawn(async move {
            shutdown(stop).await;
            signal.graceful_shutdown(Some(std::time::Duration::from_secs(10)));
        });
        #[cfg(windows)]
        windows_host::running();
        tracing::info!(address=%o.listen,"HTTPS cache ready; admin UI at /admin");
        axum_server::bind_rustls(o.listen, config)
            .handle(handle)
            .serve(router(state).into_make_service())
            .await?;
        return Ok(());
    }
    let listener = tokio::net::TcpListener::bind(o.listen).await?;
    tracing::info!(address=%listener.local_addr()?,"DCS cache ready; admin UI at /admin");
    #[cfg(windows)]
    windows_host::running();
    serve_http(
        listener,
        router(state),
        shutdown(stop),
        std::time::Duration::from_secs(10),
    )
    .await?;
    Ok(())
}
async fn serve_http(
    listener: tokio::net::TcpListener,
    app: axum::Router,
    stop: impl std::future::Future<Output = ()> + Send + 'static,
    drain_timeout: std::time::Duration,
) -> std::io::Result<()> {
    use std::future::IntoFuture;
    let (draining, mut drain_started) = tokio::sync::watch::channel(false);
    let server = axum::serve(listener, app)
        .with_graceful_shutdown(async move {
            stop.await;
            let _ = draining.send(true);
        })
        .into_future();
    tokio::pin!(server);
    tokio::select! {
        result=&mut server=>result?,
        _=async { let _=drain_started.changed().await; tokio::time::sleep(drain_timeout).await; }=>{
            tracing::warn!("HTTP graceful drain deadline reached; closing remaining connections");
        }
    }
    Ok(())
}

#[cfg(test)]
mod http_drain_tests {
    use super::*;
    #[tokio::test]
    async fn idle_server_drains_without_waiting_for_deadline() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let (stop, signal) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(serve_http(
            listener,
            axum::Router::new(),
            async move {
                let _ = signal.await;
            },
            std::time::Duration::from_secs(30),
        ));
        stop.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
    #[tokio::test]
    async fn hung_request_cannot_hold_shutdown_forever() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let entered = std::sync::Arc::new(tokio::sync::Notify::new());
        let observed = entered.clone();
        let app = axum::Router::new().route(
            "/hang",
            axum::routing::get(move || {
                let observed = observed.clone();
                async move {
                    observed.notify_one();
                    std::future::pending::<&'static str>().await
                }
            }),
        );
        let (stop, signal) = tokio::sync::oneshot::channel();
        let server = tokio::spawn(serve_http(
            listener,
            app,
            async move {
                let _ = signal.await;
            },
            std::time::Duration::from_millis(50),
        ));
        let request =
            tokio::spawn(async move { reqwest::get(format!("http://{address}/hang")).await });
        tokio::time::timeout(std::time::Duration::from_secs(2), entered.notified())
            .await
            .unwrap();
        let start = std::time::Instant::now();
        stop.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(2), server)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
        assert!(start.elapsed() >= std::time::Duration::from_millis(40));
        request.abort();
    }
}
async fn shutdown(stop: Option<tokio::sync::oneshot::Receiver<()>>) {
    if let Some(stop) = stop {
        let _ = stop.await;
        #[cfg(windows)]
        windows_host::stopping();
        return;
    }
    #[cfg(unix)]
    {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .expect("SIGTERM handler");
        tokio::select! {_=tokio::signal::ctrl_c()=>{},_=terminate.recv()=>{}}
    }
    #[cfg(not(unix))]
    {
        let _ = tokio::signal::ctrl_c().await;
    }
}

#[cfg(windows)]
mod windows_host {
    use super::service_status::{Lifecycle, Phase, Report};
    use std::{
        ffi::OsString,
        sync::{Mutex, OnceLock},
        time::Duration,
    };
    use windows_service::{
        define_windows_service,
        service::{
            ServiceControl, ServiceControlAccept, ServiceExitCode, ServiceState, ServiceStatus,
            ServiceType,
        },
        service_control_handler::{self, ServiceControlHandlerResult, ServiceStatusHandle},
        service_dispatcher,
    };
    static HANDLE: OnceLock<ServiceStatusHandle> = OnceLock::new();
    static LIFECYCLE: OnceLock<Mutex<Lifecycle>> = OnceLock::new();
    define_windows_service!(ffi_main, service_main);
    pub fn start() -> windows_service::Result<()> {
        service_dispatcher::start("DcsCache", ffi_main)
    }
    fn report(value: Report) {
        let state = match value.phase {
            Phase::Starting => ServiceState::StartPending,
            Phase::Running => ServiceState::Running,
            Phase::Stopping => ServiceState::StopPending,
            Phase::Stopped => ServiceState::Stopped,
        };
        if let Some(handle) = HANDLE.get() {
            let _ = handle.set_service_status(ServiceStatus {
                service_type: ServiceType::OWN_PROCESS,
                current_state: state,
                controls_accepted: if state == ServiceState::Running {
                    ServiceControlAccept::STOP | ServiceControlAccept::SHUTDOWN
                } else {
                    ServiceControlAccept::empty()
                },
                exit_code: if value.failed {
                    ServiceExitCode::ServiceSpecific(1)
                } else {
                    ServiceExitCode::Win32(0)
                },
                checkpoint: value.checkpoint,
                wait_hint: if matches!(value.phase, Phase::Starting | Phase::Stopping) {
                    Duration::from_secs(15)
                } else {
                    Duration::ZERO
                },
                process_id: None,
            });
        }
    }
    fn status(phase: Phase) {
        if HANDLE.get().is_none() {
            return;
        }
        let mut lifecycle = LIFECYCLE
            .get_or_init(|| Mutex::new(Lifecycle::new()))
            .lock()
            .unwrap();
        if lifecycle.transition(phase) {
            report(lifecycle.current());
        }
    }
    pub fn running() {
        status(Phase::Running)
    }
    pub fn stopping() {
        status(Phase::Stopping)
    }
    fn service_main(_args: Vec<OsString>) {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let stop = Mutex::new(Some(tx));
        let result = service_control_handler::register("DcsCache", move |control| match control {
            ServiceControl::Stop | ServiceControl::Shutdown => {
                if let Some(tx) = stop.lock().unwrap().take() {
                    let _ = tx.send(());
                }
                ServiceControlHandlerResult::NoError
            }
            ServiceControl::Interrogate => ServiceControlHandlerResult::NoError,
            _ => ServiceControlHandlerResult::NotImplemented,
        });
        let Ok(handle) = result else { return };
        let _ = HANDLE.set(handle);
        status(Phase::Starting);
        // Serialize heartbeat/report transitions so a late startup tick cannot
        // overwrite Running. Continue checkpoints during a bounded HTTP drain.
        let (done, heartbeat_stop) = std::sync::mpsc::channel::<()>();
        let heartbeat = std::thread::spawn(move || {
            while matches!(
                heartbeat_stop.recv_timeout(Duration::from_secs(5)),
                Err(std::sync::mpsc::RecvTimeoutError::Timeout)
            ) {
                let mut lifecycle = LIFECYCLE.get().unwrap().lock().unwrap();
                if let Some(value) = lifecycle.heartbeat() {
                    report(value);
                }
            }
        });
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build();
        let outcome: Result<(), String> = match (runtime, super::parse_options()) {
            (Ok(runtime), Ok(options)) => runtime
                .block_on(super::run(options, Some(rx)))
                .map_err(|e| e.to_string()),
            (Err(_), _) => Err("service runtime initialization failed".into()),
            (_, Err(_)) => {
                Err("service arguments are invalid; validate configuration interactively".into())
            }
        };
        if let Err(error) = &outcome {
            tracing::error!(error=%error,"Windows service stopped with error");
        }
        let _ = done.send(());
        let _ = heartbeat.join();
        let mut lifecycle = LIFECYCLE.get().unwrap().lock().unwrap();
        report(lifecycle.finish(outcome.is_ok()));
    }
}
