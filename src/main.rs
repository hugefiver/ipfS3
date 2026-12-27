use std::{
    future::Future,
    net::SocketAddr,
    sync::Arc,
    time::{Duration, Instant},
};

use axum::error_handling::HandleError;
use axum::extract::State;
use axum::http::{Response as HttpResponse, StatusCode};
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::serve::ListenerExt;
use axum::{Extension, Router};
use ipfs_s3_gateway::auth::GatewayAuth;
use ipfs_s3_gateway::config::{Config, DownloadRedirectConfig, RateLimits};
use ipfs_s3_gateway::import::{downloader::SourceDownloader, pipeline::ImportCoordinator};
use ipfs_s3_gateway::lifecycle::worker::start_worker_with_tiers;
use ipfs_s3_gateway::metrics::Metrics;
use ipfs_s3_gateway::rate_limit::RateLimiter;
use ipfs_s3_gateway::residency::backfill::start_worker as start_residency_backfill_worker;
use ipfs_s3_gateway::s3;
use ipfs_s3_gateway::s3::handler::S3Impl;
use ipfs_s3_gateway::state::AppState;
use ipfs_s3_gateway::zip::recovery::start_worker as start_zip_root_recovery;
use s3s::service::S3ServiceBuilder;
use s3s::validation::AwsNameValidation;
use s3s::{Body as S3Body, HttpError};
use sea_orm::DbErr;

mod diagnostics;
mod shutdown;
mod telemetry;

const READY_DEADLINE: Duration = Duration::from_secs(2);

#[derive(Debug, Clone, PartialEq, Eq)]
enum RunMode {
    Gateway,
    ReadyProbe,
    ConfigExplain,
    IssueSession {
        subject: String,
        duration_seconds: u32,
    },
    UpgradeDatabase,
}

async fn health_check() -> &'static str {
    "OK"
}

fn parse_run_mode(args: &[String]) -> anyhow::Result<RunMode> {
    match args {
        [] => Ok(RunMode::Gateway),
        [flag] if flag == "--ready-probe" => Ok(RunMode::ReadyProbe),
        [flag] if flag == "--config-explain" => Ok(RunMode::ConfigExplain),
        [flag] if flag == "--upgrade-database" => Ok(RunMode::UpgradeDatabase),
        [flag, subject, seconds] if flag == "--issue-session" => Ok(RunMode::IssueSession {
            subject: subject.clone(),
            duration_seconds: seconds
                .parse()
                .map_err(|_| anyhow::anyhow!("expected duration in seconds"))?,
        }),
        _ => anyhow::bail!(
            "usage: ipfs-s3-gateway [--ready-probe | --config-explain | --upgrade-database | --issue-session <access_key> <seconds>]"
        ),
    }
}

async fn readiness_response<F>(ping: F, deadline: Duration) -> Response
where
    F: Future<Output = Result<(), DbErr>>,
{
    match tokio::time::timeout(deadline, ping).await {
        Ok(Ok(())) => (StatusCode::OK, "READY").into_response(),
        Ok(Err(_)) => {
            tracing::warn!(failure = "error");
            (StatusCode::SERVICE_UNAVAILABLE, "NOT READY").into_response()
        }
        Err(_) => {
            tracing::warn!(failure = "timeout");
            (StatusCode::SERVICE_UNAVAILABLE, "NOT READY").into_response()
        }
    }
}

async fn ready_handler(State(state): State<Arc<AppState>>) -> Response {
    readiness_response(state.store.db().ping(), READY_DEADLINE).await
}

async fn ready_probe_url(url: &str, deadline: Duration) -> bool {
    let started = Instant::now();
    let client = match reqwest::Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .build()
    {
        Ok(client) => client,
        Err(_) => return false,
    };
    matches!(
        tokio::time::timeout(deadline.saturating_sub(started.elapsed()), async {
            let mut response = client.get(url).send().await.ok()?;
            if response.status().as_u16() != 200 {
                return Some(false);
            }
            let mut expected = b"READY".as_slice();
            while let Some(chunk) = response.chunk().await.ok()? {
                expected = expected.strip_prefix(chunk.as_ref())?;
            }
            Some(expected.is_empty())
        })
        .await,
        Ok(Some(true))
    )
}

fn probe_url(mut bind: SocketAddr) -> String {
    if bind.ip().is_unspecified() {
        bind.set_ip(if bind.is_ipv4() {
            std::net::Ipv4Addr::LOCALHOST.into()
        } else {
            std::net::Ipv6Addr::LOCALHOST.into()
        });
    }
    format!("http://{bind}/ready")
}

async fn handle_s3_error(_err: HttpError) -> HttpResponse<S3Body> {
    tracing::error!(failure = "s3_service", "s3 service error");
    HttpResponse::builder()
        .status(StatusCode::INTERNAL_SERVER_ERROR)
        .body(S3Body::from("Internal Server Error".to_string()))
        .unwrap()
}

fn gateway_app_with_root_default(
    state: Arc<AppState>,
    imports: Arc<ImportCoordinator>,
    root_default: bool,
    metrics: Option<Arc<Metrics>>,
    download_redirect: Option<DownloadRedirectConfig>,
    rate_limits: RateLimits,
) -> Router {
    let s3_impl = S3Impl::new(state.clone());
    let gateway_auth = GatewayAuth::new(state.clone());

    let s3_service = {
        let mut builder = S3ServiceBuilder::new(s3_impl);
        builder.set_validation(AwsNameValidation::new());
        builder.set_auth(gateway_auth);
        builder.set_access(ipfs_s3_gateway::access::GatewayAccess(state.clone()));
        builder.set_route(s3::route::gateway::GatewayRoute::with_root_default(
            state.clone(),
            imports,
            root_default,
        ));
        builder.build()
    };

    let app = Router::new()
        .fallback_service(HandleError::new(s3_service, handle_s3_error))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            ipfs_s3_gateway::maintenance::admit_http,
        ));
    let app = if let Some(limiter) = RateLimiter::new(rate_limits) {
        app.layer(Extension(Arc::new(limiter)))
    } else {
        app
    };
    let app = s3::http::with_download_redirect(app, download_redirect)
        .layer(axum::middleware::from_fn(
            s3::http::bridge_chunked_content_length,
        ))
        .layer(axum::middleware::from_fn_with_state(
            state.clone(),
            ipfs_s3_gateway::cors::http::bucket_cors,
        ));
    let app = if let Some(metrics) = metrics {
        app.layer(axum::middleware::from_fn_with_state(
            metrics,
            telemetry::measure_s3,
        ))
    } else {
        app
    };
    app.route("/health", get(health_check))
        .route("/ready", get(ready_handler).with_state(state))
        .layer(axum::middleware::from_fn(telemetry::record_request_status))
}

async fn run_gateway() -> anyhow::Result<()> {
    telemetry::init();

    let cfg = Config::load()?;
    let lifecycle_config = cfg.lifecycle.validate()?;
    tracing::info!(bind = %cfg.server.bind, "starting ipfs-s3-gateway");

    cfg.repo_maintenance.validate()?;
    let mut state = AppState::new(&cfg).await?;
    tracing::info!(
        build_version = env!("CARGO_PKG_VERSION"),
        pinning_providers = cfg.pinning.providers.len(),
        pinning_policies = cfg.pinning.policies.len(),
        "running gateway pinning configuration initialized (local process only)"
    );
    let import_config = cfg.imports.validate()?;
    let downloader = SourceDownloader::production(Arc::new(import_config.clone()));
    let imports = ImportCoordinator::new(import_config, downloader);

    let exporter = if let Some(bind) = cfg.metrics.bind {
        let listener = tokio::net::TcpListener::bind(bind).await?;
        tracing::info!(address = %listener.local_addr()?, "metrics listener bound");
        Some((
            listener,
            Arc::new(Metrics::new(state.pinning.effective_config())),
        ))
    } else {
        None
    };
    let metrics = exporter.as_ref().map(|(_, metrics)| Arc::clone(metrics));
    let signal = shutdown::ShutdownSignal::install()?;
    let listener = tokio::net::TcpListener::bind(cfg.server.bind)
        .await?
        .tap_io(|stream| {
            // A short final frame released after Kubo EOF must not wait for a delayed ACK.
            if let Err(error) = stream.set_nodelay(true) {
                tracing::debug!(%error, "could not enable TCP_NODELAY");
            }
        });
    let participant = Arc::get_mut(&mut state)
        .expect("unshared gateway state")
        .store
        .join_repo()
        .await?;
    let app = gateway_app_with_root_default(
        state.clone(),
        imports.clone(),
        cfg.decompress_zip.unixfs_directory_root,
        metrics.clone(),
        cfg.download_redirect,
        cfg.rate_limits,
    );

    tracing::info!("listening on {}", cfg.server.bind);
    let shutdown = tokio_util::sync::CancellationToken::new();
    let maintenance = ipfs_s3_gateway::maintenance::start(
        participant.clone(),
        state.store.db().clone(),
        state.kubo.clone(),
        cfg.repo_maintenance,
        shutdown.child_token(),
    );
    let pinning_worker =
        state
            .pinning
            .start_with_metrics(state.store.clone(), shutdown.child_token(), metrics);
    let import_worker = imports.start(state.clone(), shutdown.child_token());
    let lifecycle_worker = start_worker_with_tiers(
        state.store.clone(),
        lifecycle_config,
        shutdown.child_token(),
        state.kubo.clone(),
        state.cold_kubo.clone(),
    );
    let residency_backfill_worker = start_residency_backfill_worker(
        state.store.clone(),
        state.kubo.clone(),
        shutdown.child_token(),
    );
    let zip_root_worker = start_zip_root_recovery(
        state.store.clone(),
        state.kubo.clone(),
        shutdown.child_token(),
    );
    let server = axum::serve(
        listener,
        app.into_make_service_with_connect_info::<SocketAddr>(),
    )
    .with_graceful_shutdown(shutdown.clone().cancelled_owned());
    let metrics_shutdown = shutdown.clone();
    let servers = async move {
        let scrape = async move {
            if let Some((listener, metrics)) = exporter {
                axum::serve(listener, telemetry::metrics_app(metrics))
                    .with_graceful_shutdown(metrics_shutdown.cancelled_owned())
                    .await?;
            }
            Ok(())
        };
        tokio::try_join!(async move { server.await }, scrape)?;
        Ok(())
    };
    let workers = async move {
        let (.., maintenance_result) = tokio::join!(
            pinning_worker.shutdown(shutdown::WORKER_GRACE),
            import_worker.shutdown(shutdown::WORKER_GRACE),
            lifecycle_worker.shutdown(shutdown::WORKER_GRACE),
            residency_backfill_worker.shutdown(shutdown::WORKER_GRACE),
            zip_root_worker.shutdown(shutdown::WORKER_GRACE),
            maintenance,
        );
        if let Err(error) = maintenance_result {
            let failure_class = if error.is_panic() {
                "panic"
            } else {
                "cancelled"
            };
            tracing::error!(
                failure_class,
                "repository maintenance worker stopped unexpectedly"
            );
        }
    };
    let result = shutdown::drain(
        servers,
        signal.wait(),
        shutdown,
        workers,
        async { participant.leave().await.map_err(std::io::Error::other) },
        shutdown::EXIT_BUDGET,
    )
    .await;
    if let Err(error) = &result
        && error.kind() == std::io::ErrorKind::TimedOut
    {
        // Dropping axum's serve future alone does not terminate its spawned
        // connection tasks. End the process so no late writer/renewer survives.
        // Unfinished ownership cleanup is recovered by fenced DB lease expiry.
        tracing::error!(
            failure_class = "timeout",
            "forcing process exit; unfinished leases recover by expiry"
        );
        std::process::exit(1);
    }
    Ok(result?)
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let args = std::env::args().skip(1).collect::<Vec<_>>();
    match parse_run_mode(&args)? {
        RunMode::Gateway => run_gateway().await,
        RunMode::ConfigExplain => diagnostics::config_explain(),
        RunMode::IssueSession {
            subject,
            duration_seconds,
        } => {
            let cfg = Config::load()
                .map_err(|_| anyhow::anyhow!("unable to load gateway configuration"))?;
            let credentials = ipfs_s3_gateway::auth::GatewayCredentials::from_config(&cfg)
                .map_err(|_| anyhow::anyhow!("invalid gateway identity configuration"))?;
            let session = credentials.issue_session(&subject, duration_seconds)?;
            println!("{}", serde_json::to_string(&session)?);
            Ok(())
        }
        RunMode::UpgradeDatabase => {
            let config = Config::load()?;
            ipfs_s3_gateway::store::confirm_database(&config.storage.database_url).await?;
            println!("Database schema is current.");
            Ok(())
        }
        RunMode::ReadyProbe => match Config::load() {
            Ok(cfg) if ready_probe_url(&probe_url(cfg.server.bind), READY_DEADLINE).await => Ok(()),
            _ => std::process::exit(1),
        },
    }
}

#[cfg(test)]
mod tests {
    use std::{
        io::{self, Write},
        sync::{Arc, Mutex},
        time::Duration,
    };

    use axum::{
        Router,
        body::{Body, to_bytes},
        http::{Request, StatusCode},
        routing::get,
    };
    use ipfs_s3_gateway::{
        crypto::key::MasterKey, kubo::KuboClient, pinning::coordinator::PinningCoordinator,
        store::Store,
    };
    use sea_orm::Database;
    use tokio::{net::TcpListener, task::JoinHandle};
    use tower::ServiceExt as _;

    use super::*;

    #[derive(Clone)]
    struct CapturedWriter(Arc<Mutex<Vec<u8>>>);

    struct LogWriter(Arc<Mutex<Vec<u8>>>);

    impl Write for LogWriter {
        fn write(&mut self, buf: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write(buf)
        }

        fn flush(&mut self) -> io::Result<()> {
            self.0.lock().unwrap().flush()
        }
    }

    impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for CapturedWriter {
        type Writer = LogWriter;

        fn make_writer(&'a self) -> Self::Writer {
            LogWriter(self.0.clone())
        }
    }

    async fn test_state() -> Arc<AppState> {
        let db = Database::connect("sqlite::memory:").await.unwrap();
        ipfs_s3_gateway::store::run_migrations(&db).await.unwrap();
        Arc::new(AppState {
            kubo: KuboClient::new("http://127.0.0.1:1".to_owned()),
            cold_kubo: None,
            store: Store::new(db),
            credentials: Default::default(),
            master_key: MasterKey::from_hex(&"0".repeat(64)).unwrap(),
            pinning: PinningCoordinator::disabled_for_test(),
        })
    }

    async fn response_body(response: axum::response::Response) -> String {
        String::from_utf8(
            to_bytes(response.into_body(), usize::MAX)
                .await
                .unwrap()
                .to_vec(),
        )
        .unwrap()
    }

    fn captured_warn_subscriber() -> (Arc<Mutex<Vec<u8>>>, tracing::Dispatch) {
        let output = Arc::new(Mutex::new(Vec::new()));
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .without_time()
            .with_ansi(false)
            .with_writer(CapturedWriter(output.clone()))
            .finish();
        (output, tracing::Dispatch::new(subscriber))
    }

    async fn start_probe_server(
        status: StatusCode,
        body: &'static str,
        delay: Duration,
    ) -> (String, JoinHandle<()>) {
        let app = Router::new()
            .route(
                "/ready",
                get(move || async move {
                    tokio::time::sleep(delay).await;
                    (status, body)
                }),
            )
            .route(
                "/redirect",
                get(|| async { axum::response::Redirect::temporary("/ready") }),
            );
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        (url, server)
    }

    #[tokio::test]
    async fn ready_handler_returns_ready_when_database_is_available() {
        let app = Router::new()
            .route("/ready", get(ready_handler))
            .with_state(test_state().await);

        let response = app
            .oneshot(
                Request::builder()
                    .uri("/ready")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(response_body(response).await, "READY");
    }

    #[tokio::test]
    async fn readiness_database_error_is_redacted_and_classified() {
        let (output, subscriber) = captured_warn_subscriber();
        let response = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap();
            tracing::dispatcher::with_default(&subscriber, || {
                runtime.block_on(readiness_response(
                    async {
                        Err(sea_orm::DbErr::Custom(
                            "postgres://user:password@db/internal".to_owned(),
                        ))
                    },
                    Duration::from_millis(10),
                ))
            })
        })
        .join()
        .unwrap();

        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response_body(response).await, "NOT READY");
        let logs = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        assert!(logs.contains("failure=\"error\""), "logs: {logs}");
        assert!(!logs.contains("postgres://user:password@db/internal"));
    }

    #[tokio::test]
    async fn readiness_timeout_is_redacted_and_classified() {
        let (output, subscriber) = captured_warn_subscriber();
        let response = std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_time()
                .build()
                .unwrap();
            tracing::dispatcher::with_default(&subscriber, || {
                runtime.block_on(readiness_response(
                    std::future::pending::<Result<(), sea_orm::DbErr>>(),
                    Duration::from_millis(10),
                ))
            })
        })
        .join()
        .unwrap();

        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response_body(response).await, "NOT READY");
        let logs = String::from_utf8(output.lock().unwrap().clone()).unwrap();
        assert!(logs.contains("failure=\"timeout\""), "logs: {logs}");
        assert!(!logs.contains("http://127.0.0.1:9000/ready"));
    }

    #[test]
    fn parse_run_mode_accepts_only_the_supported_argument_shapes() {
        assert_eq!(parse_run_mode(&[]).unwrap(), RunMode::Gateway);
        assert_eq!(
            parse_run_mode(&["--ready-probe".to_owned()]).unwrap(),
            RunMode::ReadyProbe
        );
        assert_eq!(
            parse_run_mode(&["--config-explain".to_owned()]).unwrap(),
            RunMode::ConfigExplain
        );
        assert_eq!(
            parse_run_mode(&["--upgrade-database".to_owned()]).unwrap(),
            RunMode::UpgradeDatabase
        );
        assert!(parse_run_mode(&["--unknown".to_owned()]).is_err());
        assert!(parse_run_mode(&["--ready-probe".to_owned(), "extra".to_owned()]).is_err());
    }

    #[test]
    fn probe_uses_the_bind_address_and_loopback_for_wildcards() {
        for (bind, target) in [
            ("0.0.0.0:9000", "127.0.0.1:9000"),
            ("[::]:9010", "[::1]:9010"),
            ("192.0.2.1:9001", "192.0.2.1:9001"),
            ("[2001:db8::1]:9002", "[2001:db8::1]:9002"),
        ] {
            assert_eq!(
                probe_url(bind.parse().unwrap()),
                format!("http://{target}/ready")
            );
        }
    }

    #[tokio::test]
    async fn ready_probe_requires_an_exact_ready_response_within_deadline() {
        let (url, server) = start_probe_server(StatusCode::OK, "READY", Duration::ZERO).await;
        assert!(ready_probe_url(&format!("{url}/ready"), Duration::from_millis(100)).await);
        assert!(!ready_probe_url(&format!("{url}/redirect"), Duration::from_millis(100)).await);
        server.abort();

        let (url, server) =
            start_probe_server(StatusCode::SERVICE_UNAVAILABLE, "READY", Duration::ZERO).await;
        assert!(!ready_probe_url(&format!("{url}/ready"), Duration::from_millis(100)).await);
        server.abort();

        let (url, server) = start_probe_server(StatusCode::OK, "READY\n", Duration::ZERO).await;
        assert!(!ready_probe_url(&format!("{url}/ready"), Duration::from_millis(100)).await);
        server.abort();

        let (url, server) =
            start_probe_server(StatusCode::OK, "READY", Duration::from_secs(1)).await;
        assert!(!ready_probe_url(&format!("{url}/ready"), Duration::from_millis(10)).await);
        server.abort();

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/ready", listener.local_addr().unwrap());
        drop(listener);
        assert!(!ready_probe_url(&url, Duration::from_millis(100)).await);
    }
}
