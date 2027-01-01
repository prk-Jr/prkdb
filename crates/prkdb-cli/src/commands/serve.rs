use anyhow::{Context, Result};
use axum::{
    extract::{
        ws::{Message, WebSocket},
        Path, Query, State, WebSocketUpgrade,
    },
    http::{
        header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE},
        HeaderMap, Method, StatusCode,
    },
    response::IntoResponse,
    routing::get,
    Json, Router,
};
use clap::Args;
use prkdb_types::error::{Error as PrkdbError, StorageError};
use prkdb_types::storage::StorageAdapter;
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use tokio::sync::broadcast;
use tower_http::cors::{AllowOrigin, CorsLayer};

use crate::commands::collection::{self};
use crate::commands::CollectionCommands;
use crate::database_manager;
use crate::storage_keys::{is_internal_metadata_key, logical_collection_name};

const HTTP_BROADCAST_CHANNEL_CAPACITY: usize = 100;
const WEBSOCKET_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(100);

#[derive(Args, Clone)]
pub struct ServeArgs {
    /// Port to serve on
    #[arg(short, long, default_value = "8080")]
    pub port: u16,

    /// Port to serve gRPC on (for Admin & Raft)
    #[arg(long, default_value = "50051")]
    pub grpc_port: u16,

    /// Host to bind to
    #[arg(long, default_value = "127.0.0.1")]
    pub host: String,

    /// Enable Prometheus metrics endpoint at /metrics
    #[arg(long)]
    pub prometheus: bool,

    /// Serve without authorization. Development only.
    #[arg(long)]
    pub allow_anonymous: bool,

    /// Serve a multi-node cluster without authenticating Raft peers. Development only.
    ///
    /// Without this, a node with peers refuses to start unless --tls-client-ca or
    /// PRKDB_CLUSTER_SECRET is set. Raft RPCs can rewrite the log, so leaving them open
    /// is a decision that should be stated rather than defaulted into.
    #[arg(long)]
    pub allow_unauthenticated_peers: bool,

    /// Shed requests above this rate, per second. Probe endpoints are exempt.
    #[arg(long)]
    pub rate_limit: Option<u64>,

    /// PEM server certificate. Enables TLS on both the HTTP and gRPC surfaces.
    ///
    /// Before this flag existed, `start_raft_server_tls` was implemented but reachable
    /// only from an example — no shipped binary could turn TLS on (spec S-02).
    #[arg(long, requires = "tls_key")]
    pub tls_cert: Option<PathBuf>,

    /// PEM private key matching `--tls-cert`.
    #[arg(long, requires = "tls_cert")]
    pub tls_key: Option<PathBuf>,

    /// PEM CA certificate. Supplying it requires clients to present a certificate signed
    /// by this CA (mTLS), which is how Raft peers authenticate to each other.
    #[arg(long, requires = "tls_cert")]
    pub tls_client_ca: Option<PathBuf>,

    /// Enable CORS for web dashboards
    #[arg(long)]
    pub cors: bool,

    /// Enable WebSocket support for real-time data
    #[arg(long)]
    pub websockets: bool,

    /// Node ID for Raft cluster
    #[arg(long, default_value = "1")]
    pub id: u64,

    /// Peer node addresses (node_id -> gRPC SocketAddr), set programmatically
    #[arg(skip)]
    pub peers: Vec<(u64, SocketAddr)>,

    /// Public gRPC address advertised to smart clients and metadata consumers
    #[arg(skip)]
    pub advertised_grpc_address: Option<String>,

    /// Public HTTP address advertised to peer nodes for write forwarding
    #[arg(skip)]
    pub advertised_http_address: Option<String>,

    /// Explicit peer gRPC addresses advertised to smart clients (node_id -> URL)
    #[arg(skip)]
    pub peer_advertised_grpc_addresses: Option<String>,

    /// Explicit peer HTTP base URLs used for leader forwarding (node_id -> URL)
    #[arg(skip)]
    pub peer_http_addresses: Option<String>,
}

#[derive(Clone)]
struct AppState {
    _database_path: std::path::PathBuf,
    node_id: u64,
    websocket_enabled: bool,
    prometheus_enabled: bool,
    websocket_auth_token: Option<String>,
    #[allow(dead_code)] // Used for future broadcast features
    broadcast_tx: broadcast::Sender<String>,
    /// Maps node_id -> HTTP base URL (e.g., 2 -> "http://127.0.0.1:8082")
    peer_http_addrs: HashMap<u64, String>,
}

#[derive(Deserialize)]
struct DataQuery {
    limit: Option<usize>,
    offset: Option<usize>,
    filter: Option<String>,
    sort: Option<String>,
}

#[derive(Serialize)]
struct ApiResponse<T> {
    success: bool,
    data: Option<T>,
    error: Option<String>,
    total: Option<usize>,
}

#[derive(Deserialize)]
struct WsParams {
    from_offset: Option<u64>,
}

struct CollectionRecord {
    key: Vec<u8>,
    collection: String,
    id_hint: Option<String>,
    value: Vec<u8>,
}

impl<T> ApiResponse<T> {
    fn success(data: T) -> Self {
        Self {
            success: true,
            data: Some(data),
            error: None,
            total: None,
        }
    }

    fn success_with_total(data: T, total: usize) -> Self {
        Self {
            success: true,
            data: Some(data),
            error: None,
            total: Some(total),
        }
    }

    fn error(message: String) -> ApiResponse<()> {
        ApiResponse {
            success: false,
            data: None,
            error: Some(message),
            total: None,
        }
    }
}

fn peer_client_tls(
    tls: Option<&crate::tls::TlsPaths>,
    required: bool,
    host: &str,
) -> Result<Option<prkdb::raft::rpc_client::PeerTls>> {
    Ok(match (tls, required) {
        (Some(t), true) => Some(prkdb::raft::rpc_client::PeerTls {
            cert_pem: t.read_cert()?,
            key_pem: t.read_key()?,
            ca_pem: t.read_client_ca()?.unwrap_or_default(),
            domain: host.to_owned(),
        }),
        _ => None,
    })
}

pub async fn handle_serve(args: ServeArgs, output_format: crate::OutputFormat) -> Result<()> {
    let json_output = matches!(output_format, crate::OutputFormat::Json);
    macro_rules! serve_info {
        ($($arguments:tt)*) => {
            if json_output {
                eprintln!($($arguments)*);
            } else {
                println!($($arguments)*);
            }
        };
    }
    // Resolve TLS before binding anything. A server that binds first and discovers an
    // unreadable key on the first handshake has already advertised a port it cannot
    // serve; worse, one that silently falls back to plaintext is exactly the failure
    // spec S-02 describes.
    let tls = crate::tls::TlsPaths::from_args(
        args.tls_cert.clone(),
        args.tls_key.clone(),
        args.tls_client_ca.clone(),
    )?;
    if let Some(t) = &tls {
        serve_info!(
            "🔒 TLS enabled (cert {}){}",
            t.cert.display(),
            if t.requires_client_certs() {
                ", client certificates required (mTLS)"
            } else {
                ""
            }
        );
    } else {
        serve_info!("⚠️  TLS is not configured; traffic is plaintext. Pass --tls-cert/--tls-key to enable it.");
    }

    // Authorization. A cold instance has no principals and can authenticate nobody, so
    // PRKDB_BOOTSTRAP_TOKEN mints the first admin. Refusing to start otherwise is
    // deliberate: spec S-01 exists because this surface served every collection to
    // anyone who could reach the port.
    let store = prkdb::authz::PrincipalStore::new();

    // Before the database is first opened: partition 0's state machine needs this exact
    // cache, or a replicated principal reaches every node's storage and none of their
    // `resolve` calls.
    crate::database_manager::set_authz_store(store.clone());

    // Load first. Principals are persisted through the storage layer, so a restarted node
    // must recover the ones it already had — otherwise every restart would silently
    // revoke every credential and PRKDB_BOOTSTRAP_TOKEN would be required forever.
    {
        let db = crate::database_manager::get_db_instance()
            .await
            .map_err(|e| anyhow::anyhow!("opening storage to load principals: {e}"))?;
        let loaded = store
            .load(db.storage().as_ref())
            .await
            .map_err(|e| anyhow::anyhow!("loading principals: {e}"))?;
        if loaded > 0 {
            serve_info!("🔑 Loaded {loaded} principal(s) from storage");
        }

        if let Ok(token) = std::env::var("PRKDB_BOOTSTRAP_TOKEN") {
            if !token.is_empty() {
                // bootstrap_admin refuses once any principal exists, so a restart with the
                // variable still set is a no-op rather than a second back door.
                match store.bootstrap_admin(&token) {
                    Ok(admin) => {
                        store
                            .persist(db.storage().as_ref(), admin)
                            .await
                            .map_err(|e| anyhow::anyhow!("persisting bootstrap admin: {e}"))?;
                        serve_info!("🔑 Bootstrapped admin principal from PRKDB_BOOTSTRAP_TOKEN");
                    }
                    Err(prkdb::authz::BootstrapError::AlreadyInitialised { existing }) => {
                        serve_info!(
                            "🔑 PRKDB_BOOTSTRAP_TOKEN ignored; {existing} principal(s)                              already exist"
                        );
                    }
                    Err(e) => return Err(anyhow::anyhow!("{e}")),
                }
            }
        }
    }
    let authz = if store.is_empty() {
        if !args.allow_anonymous {
            anyhow::bail!(
                "No principals are configured. Set PRKDB_BOOTSTRAP_TOKEN to create an \
                 admin principal, or pass --allow-anonymous to serve without \
                 authorization (development only)."
            );
        }
        eprintln!(
            "⚠️  WARNING: serving with --allow-anonymous. Every collection is readable \
             and writable by anyone who can reach this port."
        );
        crate::authz_layer::Authz::anonymous()
    } else {
        crate::authz_layer::Authz::enabled(store.clone())
    };

    // Raft peer authentication. `RaftService` carries AppendEntries, RequestVote and
    // ReadIndex; a caller who can reach the port and is not challenged can rewrite the
    // log or forge the ReadIndex round-trip that linearizable follower reads depend on.
    //
    // Refusing to start applies only to a node that actually has peers. A single-node
    // instance has no cluster to protect, and making certificates a prerequisite for
    // `prkdb-cli serve` on a laptop would push people toward the opt-out by default.
    // mTLS requires the peer *client* to present a certificate too, so it is only
    // selectable when this node has its own cert and key to present. Choosing it from the
    // CA alone produced a node that started happily and could never form a cluster: its
    // peers dial TLS, get asked for a certificate, and have none (spec S-10).
    let peer_identity = prkdb::raft::peer_auth::PeerIdentity::from_config(
        args.tls_client_ca.is_some() && tls.is_some(),
        std::env::var("PRKDB_CLUSTER_SECRET").ok(),
    );
    if args.tls_client_ca.is_some() && tls.is_none() {
        anyhow::bail!(
            "--tls-client-ca requires --tls-cert and --tls-key: peers must present a \
             certificate to each other, and this node has none to present."
        );
    }
    if peer_identity.is_disabled() && !args.peers.is_empty() && !args.allow_unauthenticated_peers {
        anyhow::bail!(
            "This node has {} configured peer(s) but no Raft peer authentication. Pass \
             --tls-client-ca to require client certificates, set PRKDB_CLUSTER_SECRET, or \
             pass --allow-unauthenticated-peers to serve a cluster whose Raft RPCs anyone \
             who can reach the port may call.",
            args.peers.len()
        );
    }
    if peer_identity.is_disabled() {
        eprintln!(
            "⚠️  Raft peer authentication is disabled; any caller reaching this port can \
             issue AppendEntries."
        );
    } else {
        serve_info!("🔒 Raft peer authentication: {}", peer_identity.describe());
    }
    let peer_identity_requires_tls = peer_identity.requires_tls();
    let peer_auth = prkdb::raft::peer_auth::PeerAuthInterceptor::new(peer_identity);

    // The gRPC surface takes the same principals. `None` means anonymous, matching the
    // HTTP layer, so the two cannot disagree about whether the node is open.
    let grpc_authz_store = if store.is_empty() {
        None
    } else {
        Some(store.clone())
    };

    let requested_http: SocketAddr = format!("{}:{}", args.host, args.port)
        .parse()
        .context("parsing HTTP listen address")?;
    let requested_grpc: SocketAddr = format!("{}:{}", args.host, args.grpc_port)
        .parse()
        .context("parsing gRPC listen address")?;

    // SCH-02: validate the schema before binding either listener. Storage has already
    // been opened above to load principals; this obtains the same managed instance.
    let preflight_db = crate::database_manager::get_db_instance()
        .await
        .context("opening storage for schema validation")?;
    let schema_storage_path =
        crate::database_manager::try_get_database_manager()?.schema_storage_path();
    let schema_service = prkdb::raft::grpc_service::PrkDbGrpcService::with_schema_storage_path(
        std::sync::Arc::new(preflight_db),
        std::env::var("PRKDB_ADMIN_TOKEN").unwrap_or_default(),
        schema_storage_path,
    )
    .await
    .context("loading the schema registry")?;

    // Prepare HTTPS before tonic can configure TLS too. Both use the same installed
    // crypto provider; neither may report success with invalid TLS material.
    let https_config = if let Some(t) = &tls {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        Some(
            axum_server::tls_rustls::RustlsConfig::from_pem(t.read_cert()?, t.read_key()?)
                .await
                .context("building the HTTPS listener from --tls-cert/--tls-key")?,
        )
    } else {
        None
    };

    let listener = tokio::net::TcpListener::bind(requested_http)
        .await
        .with_context(|| format!("binding HTTP listener {requested_http}"))?;
    let grpc_listener = tokio::net::TcpListener::bind(requested_grpc)
        .await
        .with_context(|| format!("binding gRPC listener {requested_grpc}"))?;
    let addr = listener
        .local_addr()
        .context("reading HTTP listener address")?;
    let grpc_addr = grpc_listener
        .local_addr()
        .context("reading gRPC listener address")?;
    let node_id_label = args.id.to_string();

    if args.cors {
        serve_info!("🌐 CORS enabled for web dashboards");
    }

    if args.websockets {
        serve_info!("⚡ WebSocket support enabled for real-time data");
    }

    // Create broadcast channel for WebSocket updates
    let (broadcast_tx, _) = broadcast::channel::<String>(HTTP_BROADCAST_CHANNEL_CAPACITY);
    // PRKDB_WS_TOKEN predates the authorization model and guards only `/ws/collections/:name`
    // with a single shared secret. That route is now covered by `authz_layer`, which checks
    // a principal's permission on the named collection — strictly stronger, and per-user.
    //
    // The two conflict: both read the same `Authorization: Bearer` header, so with
    // principals configured a client presenting its own credential would fail the shared-
    // token comparison and be refused a connection it is entitled to.
    //
    // Decision (recorded in CHANGELOG): when authorization is enabled, PRKDB_WS_TOKEN is
    // ignored and a warning is printed. Under --allow-anonymous it still applies, so
    // deployments that rely on it as their only gate keep it. This can weaken nothing:
    // the case where it is dropped is the case where something stronger replaced it.
    let websocket_auth_token = std::env::var("PRKDB_WS_TOKEN")
        .ok()
        .filter(|token| !token.is_empty());
    let websocket_auth_token = match (&websocket_auth_token, args.allow_anonymous) {
        (Some(_), false) => {
            eprintln!(
                "⚠️  PRKDB_WS_TOKEN is set but ignored: WebSocket access is governed by                  principals. Grant Read on the collection instead. The variable still                  applies under --allow-anonymous."
            );
            None
        }
        _ => websocket_auth_token,
    };

    if args.prometheus {
        prkdb::prometheus_metrics::init_prometheus_metrics();
        prkdb::prometheus_metrics::SERVER_UP
            .with_label_values(&[&node_id_label])
            .set(0.0);
    }

    let peer_grpc_overrides =
        parse_node_address_overrides(args.peer_advertised_grpc_addresses.as_deref())?;
    let peer_http_overrides = parse_node_address_overrides(args.peer_http_addresses.as_deref())?;
    let advertised_http_address = resolve_advertised_http_address(
        &args.host,
        addr.port(),
        args.advertised_http_address.as_deref(),
        tls.is_some(),
    )?;
    let peer_http_addrs = build_peer_http_addresses(
        args.id,
        advertised_http_address.as_deref(),
        &args.peers,
        &peer_http_overrides,
    )?;
    let missing_peer_http_targets: Vec<u64> = args
        .peers
        .iter()
        .map(|(node_id, _)| *node_id)
        .filter(|node_id| !peer_http_addrs.contains_key(node_id))
        .collect();
    if !missing_peer_http_targets.is_empty() {
        tracing::warn!(
            "HTTP forwarding targets were not configured for peer nodes {:?}; follower write forwarding will be unavailable for those leaders",
            missing_peer_http_targets
        );
    }
    tracing::info!("Peer HTTP addresses: {:?}", peer_http_addrs);

    // Create app state
    let state = AppState {
        _database_path: std::path::PathBuf::from("./prkdb.db"),
        node_id: args.id,
        websocket_enabled: args.websockets,
        prometheus_enabled: args.prometheus,
        websocket_auth_token,
        broadcast_tx: broadcast_tx.clone(),
        peer_http_addrs,
    };

    // Build our application with routes
    let mut app = Router::new()
        .route("/", get(root_handler))
        .route("/health", get(health_handler))
        // Liveness and readiness answer different questions and must not be conflated:
        // /livez touches nothing, /readyz reports whether this node can serve.
        .route("/livez", get(crate::probes::livez_handler))
        .route("/readyz", get(crate::probes::readyz_handler))
        .route("/collections", get(list_collections_handler))
        .route("/collections/:name", get(get_collection_handler))
        .route(
            "/collections/:name/data",
            get(get_collection_data_handler).put(put_collection_data_handler),
        )
        .route(
            "/collections/:name/data/:id",
            get(get_collection_item_handler).delete(delete_collection_data_handler),
        )
        .route(
            "/collections/:name/count",
            get(get_collection_count_handler),
        )
        .route(
            "/collections/:name/schema",
            get(get_collection_schema_handler),
        );

    // Add WebSocket route if enabled
    if args.websockets {
        app = app.route("/ws/collections/:name", get(websocket_handler));
    }

    // Add metrics route if enabled
    if args.prometheus {
        app = app.route("/metrics", get(metrics_handler));
    }

    // Add state
    let app = app.with_state(state);

    // Principal management. Mounted with its own state because it needs the live store,
    // not AppState; `authz_layer` requires Admin on every /admin/ path.
    //
    // Only mounted when authorization is on: with --allow-anonymous there is no store to
    // administer, and exposing an unauthenticated endpoint that mints credentials would
    // be strictly worse than the anonymous mode it sits inside.
    let app = match &grpc_authz_store {
        Some(store) => {
            let admin = crate::admin_principals::PrincipalAdmin::new(store.clone());
            app.merge(
                Router::new()
                    .route(
                        "/admin/principals",
                        get(crate::admin_principals::list).put(crate::admin_principals::upsert),
                    )
                    .route(
                        "/admin/principals/:name",
                        axum::routing::delete(crate::admin_principals::revoke),
                    )
                    .with_state(admin),
            )
        }
        None => app,
    };

    // Rate limiting sits outside authorization: shedding load must not require first
    // resolving a credential, or the limiter cannot protect the thing it guards.
    let rate_limit = match args.rate_limit {
        Some(n) => {
            serve_info!("🚦 Rate limit: {n} requests/sec (probe endpoints exempt)");
            crate::probes::RateLimit::per_second(n)
        }
        None => crate::probes::RateLimit::disabled(),
    };
    let app = app.layer(axum::middleware::from_fn_with_state(
        rate_limit,
        crate::probes::limit,
    ));

    // Authorization runs before CORS so a rejected request never reaches a handler.
    let app = app.layer(axum::middleware::from_fn_with_state(
        authz.clone(),
        crate::authz_layer::authorize,
    ));

    // Add CORS middleware if enabled
    let app = if args.cors {
        app.layer(build_cors_layer(&args.host, addr.port())?)
    } else {
        app
    };

    // Configure and retain the gRPC transport under the owning CLI lifecycle.
    let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
    let advertised_grpc_address = resolve_advertised_grpc_address(
        &args.host,
        grpc_addr.port(),
        args.advertised_grpc_address.as_deref(),
    )?;
    let advertised_grpc_address = if tls.is_some() && args.advertised_grpc_address.is_none() {
        advertised_grpc_address.replacen("http://", "https://", 1)
    } else {
        advertised_grpc_address
    };
    let advertised_node_addresses = build_advertised_node_addresses(
        args.id,
        &advertised_grpc_address,
        &args.peers,
        &peer_grpc_overrides,
    );
    let db = crate::database_manager::get_db_instance()
        .await
        .context("opening storage for the gRPC service")?;
    let service = schema_service
        .with_authz_enforced(grpc_authz_store.is_some())
        .with_anonymous_access(args.allow_anonymous)
        .with_local_node_id(args.id)
        .with_public_address(advertised_grpc_address)
        .with_advertised_node_addresses(advertised_node_addresses);

    // Start Multi-Raft partitions (background tasks)
    // Skip serving Partition 0's Raft server here, as we'll multiplex it on the main gRPC server below
    // This avoids port collision on 50051
    let rpc_pool = std::sync::Arc::new({
        let pool = prkdb::raft::RpcClientPool::new(args.id);
        // Dial peers the same way they listen. Without this the pool builds
        // `http://` and the handshake fails against a TLS peer.
        match peer_client_tls(tls.as_ref(), peer_identity_requires_tls, &args.host)? {
            Some(identity) => pool.with_tls(identity),
            None => pool,
        }
    });
    db.start_multi_raft(rpc_pool, &[0]);

    use prkdb::raft::rpc::prk_db_service_server::PrkDbServiceServer;
    use prkdb::raft::rpc::raft_service_server::RaftServiceServer;
    use prkdb::raft::service::RaftServiceImpl;
    use tonic::transport::Server;

    // Preserve the existing rate-limit/authz order and peer interceptor.
    let mut builder = Server::builder()
        .layer(tower::util::option_layer(args.rate_limit.map(
            prkdb::raft::grpc_rate_limit::GrpcRateLimitLayer::per_second,
        )))
        .layer(prkdb::raft::authz_interceptor::AuthzGrpcLayer::new(
            grpc_authz_store,
        ));
    if let Some(t) = &tls {
        builder = builder
            .tls_config(t.tonic_config().context("reading gRPC TLS material")?)
            .context("configuring gRPC TLS")?;
    }
    let mut router = builder.add_service(PrkDbServiceServer::new(service));
    if let Some(pm) = &db.partition_manager {
        serve_info!("✨ Multiplexing Raft Service (All Partitions) on main port");
        router = router.add_service(RaftServiceServer::with_interceptor(
            RaftServiceImpl::new(pm.clone()),
            peer_auth.clone(),
        ));
    }
    let incoming = tonic::transport::server::TcpIncoming::from_listener(grpc_listener, true, None)
        .map_err(anyhow::Error::from_boxed)
        .context("configuring the retained gRPC listener")?;
    let grpc_shutdown = shutdown_rx.clone();
    let grpc = async move {
        router
            .serve_with_incoming_shutdown(incoming, wait_for_shutdown(grpc_shutdown))
            .await
            .with_context(|| format!("serving gRPC on {grpc_addr}"))
    };

    // Construct each server around its retained listener before reporting startup.
    let shutdown_db = crate::database_manager::get_db_instance().await.ok();
    let shutdown = prepare_shutdown_signal()?;
    let tls_handle = https_config.as_ref().map(|_| axum_server::Handle::new());
    let http: std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send>> =
        if let Some(rustls) = https_config {
            let server = axum_server::from_tcp_rustls(listener.into_std()?, rustls)
                .context("configuring the retained HTTPS listener")?;
            let handle = tls_handle.clone().expect("TLS shutdown handle");
            Box::pin(async move {
                server
                    .handle(handle)
                    .serve(app.into_make_service())
                    .await
                    .with_context(|| format!("serving HTTPS on {addr}"))
            })
        } else {
            Box::pin(async move {
                axum::serve(listener, app.into_make_service())
                    .with_graceful_shutdown(wait_for_shutdown(shutdown_rx))
                    .await
                    .with_context(|| format!("serving HTTP on {addr}"))
            })
        };

    let scheme = if tls.is_some() { "https" } else { "http" };
    if json_output {
        use std::io::Write;
        println!(
            "{}",
            json!({
                "event": "server_listening",
                "http_address": addr.to_string(),
                "grpc_address": grpc_addr.to_string(),
                "http_url": format!("{scheme}://{addr}"),
                "grpc_url": format!("{scheme}://{grpc_addr}"),
            })
        );
        std::io::stdout()
            .flush()
            .context("flushing server listening record")?;
    } else {
        println!("✅ Server started successfully!");
        println!("🚀 PrkDB HTTP server on {scheme}://{addr}");
        println!("🚀 PrkDB gRPC server on {scheme}://{grpc_addr}");
        println!("🔗 Available endpoints:");
        println!("   GET  /               - API documentation");
        println!("   GET  /health         - Health check");
        println!("   GET  /collections    - List all collections");
        println!("   GET  /collections/{{name}}       - Collection details");
        println!("   GET  /collections/{{name}}/data  - Collection data");
        println!("   GET  /collections/{{name}}/count - Collection count");
        println!("   GET  /collections/{{name}}/schema - Collection schema");
        if args.websockets {
            println!("   WS   /ws/collections/{{name}}   - Real-time updates");
        }
        if args.prometheus {
            println!("📊 Prometheus metrics at {scheme}://{addr}/metrics");
        }
    }
    if args.prometheus {
        prkdb::prometheus_metrics::SERVER_UP
            .with_label_values(&[&node_id_label])
            .set(1.0);
    }
    let result = supervise_servers(http, grpc, shutdown, move || {
        shutdown_tx.send_replace(true);
        if let Some(handle) = tls_handle {
            handle.graceful_shutdown(Some(std::time::Duration::from_secs(10)));
        }
    })
    .await;
    // Normal shutdown joins both transports before flushing. Transport failure signals
    // shutdown and drops sibling serving ownership before reaching this flush/result.
    if let Some(db) = shutdown_db {
        if let Err(error) = flush_db_state(&db).await {
            eprintln!("⚠️ Failed to flush storage during shutdown: {error}");
        }
    }

    if args.prometheus {
        prkdb::prometheus_metrics::SERVER_UP
            .with_label_values(&[&node_id_label])
            .set(0.0);
    }

    serve_info!("\n👋 Server shutting down...");
    result
}

async fn supervise_servers<H, G, S, F>(http: H, grpc: G, shutdown: S, stop: F) -> Result<()>
where
    H: std::future::Future<Output = Result<()>>,
    G: std::future::Future<Output = Result<()>>,
    S: std::future::Future<Output = ()>,
    F: FnOnce(),
{
    tokio::pin!(http, grpc, shutdown);
    let result = tokio::select! {
        result = &mut http => Some(result.context("HTTP server stopped")
            .and_then(|()| Err(anyhow::anyhow!("HTTP server stopped unexpectedly")))),
        result = &mut grpc => Some(result.context("gRPC server stopped")
            .and_then(|()| Err(anyhow::anyhow!("gRPC server stopped unexpectedly")))),
        _ = &mut shutdown => None,
    };
    // Signal before dropping a sibling on failure. On normal shutdown, both serving
    // futures finish before the caller flushes storage.
    stop();
    if let Some(result) = result {
        result
    } else {
        let (http_result, grpc_result) = tokio::join!(http, grpc);
        http_result.and(grpc_result)
    }
}

async fn wait_for_shutdown(mut receiver: tokio::sync::watch::Receiver<bool>) {
    while !*receiver.borrow_and_update() {
        if receiver.changed().await.is_err() {
            return;
        }
    }
}

fn prepare_shutdown_signal() -> Result<impl std::future::Future<Output = ()>> {
    // Register synchronously so a signal sent immediately after server_listening is
    // handled by the graceful shutdown path, even before its future is first polled.
    #[cfg(unix)]
    let ctrl_c = {
        let mut interrupt =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())
                .context("installing Ctrl+C handler")?;
        async move {
            interrupt.recv().await;
        }
    };
    #[cfg(windows)]
    let ctrl_c = {
        let mut interrupt =
            tokio::signal::windows::ctrl_c().context("installing Ctrl+C handler")?;
        async move {
            interrupt.recv().await;
        }
    };
    #[cfg(not(any(unix, windows)))]
    let ctrl_c = async {
        tokio::signal::ctrl_c()
            .await
            .expect("failed to install Ctrl+C handler");
    };
    #[cfg(unix)]
    let terminate = {
        let mut terminate =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
                .context("installing SIGTERM handler")?;
        async move {
            terminate.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();
    Ok(async move {
        tokio::select! {
            _ = ctrl_c => {},
            _ = terminate => {},
        }
    })
}

async fn root_handler() -> impl IntoResponse {
    Json(json!({
        "name": "PrkDB HTTP API",
        "version": env!("CARGO_PKG_VERSION"),
        "description": "HTTP API for PrkDB collections and metrics",
        "endpoints": {
            "collections": "/collections",
            "health": "/health",
            "documentation": "/"
        }
    }))
}

async fn health_handler(State(state): State<AppState>) -> impl IntoResponse {
    match crate::database_manager::get_db_instance().await {
        Ok(db) => {
            let (partitions, leaders_ready) = if let Some(pm) = &db.partition_manager {
                let stats = pm.get_statistics().await;
                (stats.total_partitions, stats.leaders_count)
            } else {
                (1, 1)
            };

            // A node whose WAL writer has stopped publishing is not healthy, however
            // cheerfully it answers HTTP. Before this it reported "healthy" while every
            // write queued behind it blocked forever, which is the worst combination
            // available: an operator watching this endpoint sees nothing wrong while the
            // clients see nothing at all.
            let write_path = db.storage().write_path_health();
            let body = json!({
                "status": if write_path.healthy { "healthy" } else { "unhealthy" },
                "database": "connected",
                "node_id": state.node_id,
                "websockets": state.websocket_enabled,
                "metrics": state.prometheus_enabled,
                "partitions": partitions,
                "leaders_ready": leaders_ready,
                "write_path": {
                    "healthy": write_path.healthy,
                    "reason": write_path.reason,
                    "queue_depth": write_path.queue_depth,
                    "oldest_unpublished_age_ms": write_path.oldest_unpublished_age_ms,
                    "last_publish_age_ms": write_path.last_publish_age_ms,
                },
                "timestamp": time::OffsetDateTime::now_utc().format(&time::format_description::well_known::Rfc3339).expect("current UTC time is RFC 3339")
            });

            if write_path.healthy {
                Json(body).into_response()
            } else {
                (StatusCode::SERVICE_UNAVAILABLE, Json(body)).into_response()
            }
        }
        Err(e) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "status": "unhealthy",
                "database": "error",
                "error": e.to_string(),
                "timestamp": time::OffsetDateTime::now_utc().format(&time::format_description::well_known::Rfc3339).expect("current UTC time is RFC 3339")
            })),
        )
            .into_response(),
    }
}

/// List collections, narrowed to what the caller may see.
///
/// # Why this filters rather than refusing
///
/// The route needs *some* grant, so a principal with `Read` on `users` reaches it. Showing
/// them every collection in the database would leak the schema of collections they cannot
/// touch — names alone often say more than they should. Returning 403 instead would be
/// wrong the other way: they are entitled to see their own.
///
/// A caller entitled to nothing gets `200` with an empty list, not `403`. The request was
/// permitted; the answer is empty. Conflating "you may not ask" with "there is nothing"
/// makes the two indistinguishable to a client.
///
/// The principal arrives via extensions from `authz_layer::authorize`. Its absence means
/// authorization is disabled, in which case there is nothing to filter by.
async fn list_collections_handler(
    principal: Option<axum::Extension<prkdb::authz::Principal>>,
) -> impl IntoResponse {
    match execute_collection_command(CollectionCommands::List).await {
        Ok(output) => {
            let output = match principal {
                Some(axum::Extension(principal)) => filter_collections(output, &principal),
                None => output,
            };
            // Extract the total from the inner data for the outer response
            let total = output.get("total").and_then(|t| t.as_u64()).unwrap_or(0) as usize;
            Json(ApiResponse::success_with_total(output, total)).into_response()
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiResponse::<Value>::error(e.to_string())),
        )
            .into_response(),
    }
}

/// Drop collections the principal cannot read, and correct the total to match.
///
/// A `total` left at the unfiltered count would tell the caller exactly how many
/// collections they are not allowed to see, which is most of what hiding them was for.
fn filter_collections(mut output: Value, principal: &prkdb::authz::Principal) -> Value {
    use prkdb::authz::Permission;

    let Some(list) = output.get_mut("collections").and_then(|c| c.as_array_mut()) else {
        return output;
    };

    // `get_collections_list` emits an array of plain strings. Objects with a `name` field
    // are accepted too, so a future richer shape does not silently stop being filtered —
    // a filter that quietly matches nothing would leak everything.
    list.retain(|entry| {
        let name = match entry {
            Value::String(name) => Some(name.as_str()),
            other => other.get("name").and_then(|n| n.as_str()),
        };
        name.is_some_and(|name| principal.permits(name, Permission::Read))
    });

    let visible = list.len();
    if let Some(total) = output.get_mut("total") {
        *total = Value::from(visible);
    }
    output
}

async fn get_collection_handler(Path(name): Path<String>) -> impl IntoResponse {
    match execute_collection_command(CollectionCommands::Describe { name }).await {
        Ok(output) => Json(ApiResponse::success(output)).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiResponse::<Value>::error(e.to_string())),
        )
            .into_response(),
    }
}

async fn get_collection_data_handler(
    Path(name): Path<String>,
    Query(params): Query<DataQuery>,
) -> impl IntoResponse {
    let limit = params.limit.unwrap_or(20);
    let offset = params.offset.unwrap_or(0);

    let cmd = CollectionCommands::Data {
        name,
        limit,
        offset,
        filter: params.filter,
        sort: params.sort,
    };

    match execute_collection_command(cmd).await {
        Ok(output) => Json(ApiResponse::success(output)).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiResponse::<Value>::error(e.to_string())),
        )
            .into_response(),
    }
}

async fn get_collection_item_handler(
    Path((name, id)): Path<(String, String)>,
) -> impl IntoResponse {
    let db = match crate::database_manager::get_db_instance().await {
        Ok(db) => db,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ApiResponse::<Value>::error(e.to_string())),
            )
                .into_response()
        }
    };

    if db.partition_manager.is_none() {
        // The record's key from the collection catalog (KEY-01), for a string id.
        match db.get_collection_record(&name, &id).await {
            Ok(Some(bytes)) => {
                return match decode_stored_value(&bytes) {
                    Ok(value) => Json(ApiResponse::success(enrich_collection_value(
                        value,
                        Some(&id),
                    )))
                    .into_response(),
                    Err(e) => (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(ApiResponse::<Value>::error(e.to_string())),
                    )
                        .into_response(),
                };
            }
            Ok(None) => {}
            Err(e) => {
                return (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(ApiResponse::<Value>::error(e.to_string())),
                )
                    .into_response()
            }
        }
    }

    let records = match scan_collection_records(&name).await {
        Ok(records) => records,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ApiResponse::<Value>::error(e.to_string())),
            )
                .into_response()
        }
    };

    for record in records {
        let matches_id = if record.id_hint.as_deref() == Some(id.as_str()) {
            true
        } else {
            match decode_stored_value(&record.value) {
                Ok(value) => json_value_matches_id(&value, &id),
                Err(e) => {
                    return (
                        StatusCode::INTERNAL_SERVER_ERROR,
                        Json(ApiResponse::<Value>::error(e.to_string())),
                    )
                        .into_response()
                }
            }
        };

        if !matches_id {
            continue;
        }

        let bytes = if db.partition_manager.is_some() {
            match db.get_follower_read(&record.key).await {
                Ok(Some(bytes)) => bytes,
                Ok(None) => continue,
                Err(e) => {
                    return (
                        StatusCode::SERVICE_UNAVAILABLE,
                        Json(ApiResponse::<Value>::error(format!(
                            "Consistent collection read failed: {}",
                            e
                        ))),
                    )
                        .into_response()
                }
            }
        } else {
            record.value
        };

        return match decode_stored_value(&bytes) {
            Ok(value) => Json(ApiResponse::success(enrich_collection_value(
                value,
                record.id_hint.as_deref(),
            )))
            .into_response(),
            Err(e) => (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(ApiResponse::<Value>::error(e.to_string())),
            )
                .into_response(),
        };
    }

    (
        StatusCode::NOT_FOUND,
        Json(ApiResponse::<Value>::error(format!(
            "Record '{}' not found in collection '{}'",
            id, name
        ))),
    )
        .into_response()
}

async fn put_collection_data_handler(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Json(data): Json<serde_json::Value>,
) -> impl IntoResponse {
    let db = match crate::database_manager::get_db_instance().await {
        Ok(db) => db,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": e.to_string()})),
            )
                .into_response()
        }
    };

    // Extract ID
    let id = match data.get("id").and_then(|v| v.as_str()) {
        Some(id) => id.to_string(),
        None => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": "Data must have 'id' field"})),
            )
                .into_response()
        }
    };

    let value = match serde_json::to_vec(&data) {
        Ok(v) => v,
        Err(e) => {
            return (
                StatusCode::BAD_REQUEST,
                Json(json!({"error": e.to_string()})),
            )
                .into_response()
        }
    };

    // The storage key comes from the collection catalog (KEY-01): the record is the one
    // typed APIs, stats and `FetchSegment` see.
    match db.put_collection_record(&name, &id, &value).await {
        Ok(_) => Json(json!({"success": true, "id": id})).into_response(),
        Err(e) => {
            let err_str = e.to_string();
            // Check for NotLeader error and forward to leader
            if let Some(leader_id) = leader_id_from_error(&e) {
                if let Some(leader_url) = state.peer_http_addrs.get(&leader_id) {
                    // Forward the PUT to the leader's HTTP endpoint
                    let forward_url = format!("{}/collections/{}/data", leader_url, name);
                    match reqwest::Client::new()
                        .put(&forward_url)
                        .json(&data)
                        .send()
                        .await
                    {
                        Ok(resp) if resp.status().is_success() => {
                            Json::<Value>(json!({"success": true, "id": id, "forwarded_to": leader_id}))
                                .into_response()
                        }
                        Ok(resp) => {
                            let status = resp.status().as_u16();
                            let body = resp.text().await.unwrap_or_default();
                            (
                                StatusCode::from_u16(status)
                                    .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                                Json::<Value>(json!({"error": body, "forwarded_to": leader_id})),
                            )
                                .into_response()
                        }
                        Err(fwd_err) => (
                            StatusCode::BAD_GATEWAY,
                            Json::<Value>(json!({"error": format!("Forward failed: {}", fwd_err), "leader_id": leader_id})),
                        )
                            .into_response(),
                    }
                } else {
                    (
                        StatusCode::SERVICE_UNAVAILABLE,
                        Json(json!({"error": err_str, "leader_id": leader_id})),
                    )
                        .into_response()
                }
            } else {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({"error": err_str})),
                )
                    .into_response()
            }
        }
    }
}

async fn delete_collection_data_handler(
    State(state): State<AppState>,
    Path((name, id)): Path<(String, String)>,
) -> impl IntoResponse {
    let db = match crate::database_manager::get_db_instance().await {
        Ok(db) => db,
        Err(e) => {
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(json!({"error": e.to_string()})),
            )
                .into_response()
        }
    };

    match db.delete_collection_record(&name, &id).await {
        Ok(_) => Json(json!({"success": true, "id": id})).into_response(),
        Err(e) => {
            let err_str = e.to_string();
            if let Some(leader_id) = leader_id_from_error(&e) {
                if let Some(leader_url) = state.peer_http_addrs.get(&leader_id) {
                    let forward_url = format!("{}/collections/{}/data/{}", leader_url, name, id);
                    match reqwest::Client::new().delete(&forward_url).send().await {
                        Ok(resp) if resp.status().is_success() => {
                            Json::<Value>(json!({"success": true, "id": id, "forwarded_to": leader_id}))
                                .into_response()
                        }
                        Ok(resp) => {
                            let status = resp.status().as_u16();
                            let body = resp.text().await.unwrap_or_default();
                            (
                                StatusCode::from_u16(status)
                                    .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
                                Json::<Value>(json!({"error": body, "forwarded_to": leader_id})),
                            )
                                .into_response()
                        }
                        Err(fwd_err) => (
                            StatusCode::BAD_GATEWAY,
                            Json::<Value>(json!({"error": format!("Forward failed: {}", fwd_err), "leader_id": leader_id})),
                        )
                            .into_response(),
                    }
                } else {
                    (
                        StatusCode::SERVICE_UNAVAILABLE,
                        Json(json!({"error": err_str, "leader_id": leader_id})),
                    )
                        .into_response()
                }
            } else {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    Json(json!({"error": err_str})),
                )
                    .into_response()
            }
        }
    }
}

fn leader_id_from_error(err: &PrkdbError) -> Option<u64> {
    match err {
        PrkdbError::Storage(StorageError::NotLeader { leader_id }) => *leader_id,
        PrkdbError::Storage(StorageError::Internal(message)) | PrkdbError::Internal(message) => {
            parse_leader_id_from_message(message)
        }
        _ => None,
    }
}

/// Parse leader node ID from a legacy "Not leader. Leader is Some(N)" error string
fn parse_leader_id_from_message(err: &str) -> Option<u64> {
    // Match pattern: "Not leader. Leader is Some(N)"
    if let Some(pos) = err.find("Leader is Some(") {
        let start = pos + "Leader is Some(".len();
        if let Some(end) = err[start..].find(')') {
            return err[start..start + end].parse::<u64>().ok();
        }
    }
    None
}

fn resolve_advertised_grpc_address(
    host: &str,
    grpc_port: u16,
    explicit_address: Option<&str>,
) -> Result<String> {
    if let Some(address) = explicit_address {
        return normalize_http_address(address);
    }

    if matches!(host, "0.0.0.0" | "::" | "[::]") {
        anyhow::bail!(
            "A public gRPC address must be provided with --advertised-grpc-address or PRKDB_ADVERTISED_GRPC_ADDR when binding to {}",
            host
        );
    }

    Ok(format!("http://{}:{}", host, grpc_port))
}

fn normalize_http_address(address: &str) -> Result<String> {
    if address.starts_with("http://") || address.starts_with("https://") {
        return Ok(address.to_string());
    }

    Ok(format!("http://{}", address))
}

fn resolve_advertised_http_address(
    host: &str,
    port: u16,
    explicit_address: Option<&str>,
    tls: bool,
) -> Result<Option<String>> {
    if let Some(address) = explicit_address {
        return normalize_http_address(address).map(Some);
    }

    if matches!(host, "0.0.0.0" | "::" | "[::]") {
        return Ok(None);
    }

    let scheme = if tls { "https" } else { "http" };
    Ok(Some(format!("{scheme}://{host}:{port}")))
}

fn parse_node_address_overrides(value: Option<&str>) -> Result<HashMap<u64, String>> {
    let mut overrides = HashMap::new();

    let Some(value) = value else {
        return Ok(overrides);
    };

    for entry in value
        .split(',')
        .map(str::trim)
        .filter(|entry| !entry.is_empty())
    {
        let (node_id_str, address) = entry
            .split_once('=')
            .or_else(|| entry.split_once('@'))
            .ok_or_else(|| anyhow::anyhow!("Invalid node address override '{entry}'"))?;
        let node_id = node_id_str
            .parse::<u64>()
            .map_err(|_| anyhow::anyhow!("Invalid node ID in override '{entry}'"))?;
        let normalized = normalize_http_address(address)?;

        if overrides.insert(node_id, normalized).is_some() {
            anyhow::bail!("Duplicate node address override for node {node_id}");
        }
    }

    Ok(overrides)
}

fn build_advertised_node_addresses(
    local_node_id: u64,
    local_public_address: &str,
    peers: &[(u64, SocketAddr)],
    overrides: &HashMap<u64, String>,
) -> HashMap<u64, String> {
    let mut node_addresses: HashMap<u64, String> = peers
        .iter()
        .filter_map(|(node_id, address)| {
            overrides
                .get(node_id)
                .cloned()
                .or_else(|| (!address.ip().is_unspecified()).then(|| format!("http://{}", address)))
                .map(|value| (*node_id, value))
        })
        .collect();
    node_addresses.insert(local_node_id, local_public_address.to_string());
    node_addresses
}

fn build_peer_http_addresses(
    local_node_id: u64,
    local_public_address: Option<&str>,
    peers: &[(u64, SocketAddr)],
    overrides: &HashMap<u64, String>,
) -> Result<HashMap<u64, String>> {
    let mut node_addresses = HashMap::new();

    if let Some(address) = local_public_address {
        node_addresses.insert(local_node_id, normalize_http_address(address)?);
    }

    for (node_id, _) in peers {
        if let Some(address) = overrides.get(node_id) {
            node_addresses.insert(*node_id, address.clone());
        }
    }

    Ok(node_addresses)
}

async fn get_collection_count_handler(Path(name): Path<String>) -> impl IntoResponse {
    match execute_collection_command(CollectionCommands::Count { name }).await {
        Ok(output) => Json(ApiResponse::success(output)).into_response(),
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiResponse::<Value>::error(e.to_string())),
        )
            .into_response(),
    }
}

async fn get_collection_schema_handler(Path(name): Path<String>) -> impl IntoResponse {
    // Use describe command to get schema information
    match execute_collection_command(CollectionCommands::Describe { name }).await {
        Ok(output) => {
            // Extract schema information from the describe output
            if let Value::Object(ref obj) = output {
                if let Some(schema) = obj.get("schema_info") {
                    return Json(ApiResponse::success(schema.clone())).into_response();
                }
            }
            Json(ApiResponse::success(json!({
                "schema": "Schema information not available",
                "full_description": output
            })))
            .into_response()
        }
        Err(e) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ApiResponse::<Value>::error(e.to_string())),
        )
            .into_response(),
    }
}

async fn websocket_handler(
    ws: WebSocketUpgrade,
    Path(collection_name): Path<String>,
    Query(params): Query<WsParams>,
    State(state): State<AppState>,
    headers: HeaderMap,
) -> impl IntoResponse {
    if let Some(expected_token) = &state.websocket_auth_token {
        let provided_token = extract_bearer_token(&headers);
        // Constant-time: `!=` on the token leaks its prefix through response timing, one
        // byte at a time, which is the whole reason the rest of the codebase compares
        // credentials with `subtle`.
        let matches = provided_token.as_deref().is_some_and(|provided| {
            use subtle::ConstantTimeEq;
            provided.len() == expected_token.len()
                && bool::from(provided.as_bytes().ct_eq(expected_token.as_bytes()))
        });
        if !matches {
            return (
                StatusCode::UNAUTHORIZED,
                Json(ApiResponse::<Value>::error(
                    "Missing or invalid WebSocket bearer token".to_string(),
                )),
            )
                .into_response();
        }
    }

    ws.on_upgrade(move |socket| websocket_connection(socket, collection_name, params, state))
        .into_response()
}

async fn websocket_connection(
    mut socket: WebSocket,
    collection_name: String,
    params: WsParams,
    _state: AppState,
) {
    eprintln!("🔌 WebSocket connected for collection: {}", collection_name);

    // Get database instance
    let db = match crate::database_manager::get_db_instance().await {
        Ok(db) => std::sync::Arc::new(db),
        Err(e) => {
            let _ = socket
                .send(Message::Text(
                    json!({
                        "type": "error",
                        "message": format!("Failed to get database instance: {}", e)
                    })
                    .to_string(),
                ))
                .await;
            return;
        }
    };

    let mut last_sequence = 0u64;

    // Determine start offset
    if let Some(offset) = params.from_offset {
        last_sequence = offset;
    } else {
        // Default behavior: start from latest
        // Attempt to find current max sequence for this collection
        {
            // Simple scan to find max sequence (expensive for large history, but okay for MVP/small collections)
            let prefix = format!("{}:", collection_name);
            if let Ok(entries) = load_outbox_entries(&db).await {
                for (id, _) in entries {
                    if id.starts_with(&prefix) {
                        // Find max sequence
                        if let Some(seq_str) = id.rsplit(':').next() {
                            if let Ok(seq) = seq_str.parse::<u64>() {
                                last_sequence = last_sequence.max(seq);
                            }
                        }
                    }
                }
            }
        }
    }

    // Send initial connection success
    if socket
        .send(Message::Text(
            json!({
                "type": "connected",
                "collection": collection_name,
                "timestamp": time::OffsetDateTime::now_utc().format(&time::format_description::well_known::Rfc3339).expect("current UTC time is RFC 3339"),
                "start_offset": last_sequence
            })
            .to_string(),
        ))
        .await
        .is_err()
    {
        return;
    }

    // Poll loop
    let mut interval = tokio::time::interval(WEBSOCKET_POLL_INTERVAL);
    let prefix = format!("{}:", collection_name);

    loop {
        tokio::select! {
            _ = interval.tick() => {
                match load_outbox_entries(&db).await {
                    Ok(entries) => {
                        let mut new_sequence = last_sequence;
                        let mut updates = Vec::new();

                        // Filter and sort entries strictly > last_sequence
                        for (id, bytes) in entries {
                             if !id.starts_with(&prefix) { continue; }

                             // Parse sequence
                             let seq = if let Some(seq_str) = id.rsplit(':').next() {
                                if let Ok(s) = seq_str.parse::<u64>() { s } else { continue; }
                             } else { continue; };

                             if seq > last_sequence {
                                 // Try to decode payload
                                 // 1. Try raw JSON (SledAdapter default)
                                 if let Ok(json_val) = serde_json::from_slice::<Value>(&bytes) {
                                     updates.push((seq, json_val));
                                     new_sequence = new_sequence.max(seq);
                                 }
                                 // 2. Try skipping 4-byte header (Raft/Legacy)
                                 else if bytes.len() > 4 {
                                     // Skip 4 bytes (variant index)
                                     let payload = &bytes[4..];
                                     // Try to convert to JSON
                                     if let Ok(json_val) = crate::commands::collection::try_bincode_to_json(payload) {
                                         updates.push((seq, json_val));
                                         new_sequence = new_sequence.max(seq);
                                     }
                                 }
                             }
                        }

                        // Sort by sequence to ensure order
                        updates.sort_by_key(|(seq, _)| *seq);

                        for (seq, data) in updates {
                            let message = json!({
                                "type": "update",
                                "collection": collection_name,
                                "data": data,
                                "offset": seq,
                                "timestamp": time::OffsetDateTime::now_utc().format(&time::format_description::well_known::Rfc3339).expect("current UTC time is RFC 3339")
                            });

                            if socket.send(Message::Text(message.to_string())).await.is_err() {
                                return;
                            }
                        }

                        last_sequence = new_sequence;
                    }
                    Err(e) => {
                        let _ = socket
                            .send(Message::Text(
                                json!({
                                    "type": "error",
                                    "message": e.to_string()
                                })
                                .to_string(),
                            ))
                            .await;
                        break;
                    }
                }
            }
            msg = socket.recv() => {
                match msg {
                    Some(Ok(Message::Close(_))) => break,
                    Some(Err(_)) => break,
                    Some(Ok(Message::Text(text))) => {
                         // Optional: Handle client commands like "seek" or "pause"
                         eprintln!("Received WS message from client: {}", text);
                    }
                    _ => {}
                }
            }
        }
    }

    eprintln!(
        "🔌 WebSocket disconnected for collection: {}",
        collection_name
    );
}

async fn metrics_handler(State(state): State<AppState>) -> impl IntoResponse {
    // Sample the write path here rather than on a timer. These series exist to report a
    // background task that has stopped; putting a second background task in charge of
    // reporting it means the reporter can stop the same way, and a stalled reporter for a
    // stall detector publishes "healthy" forever.
    if let Ok(db) = crate::database_manager::get_db_instance().await {
        let health = db.storage().write_path_health();
        prkdb::prometheus_metrics::set_write_path_metrics(
            &state.node_id.to_string(),
            health.healthy,
            health.queue_depth,
            health.oldest_unpublished_age_ms,
            health.last_publish_age_ms,
            health.publishes_total,
            health.direct_appends_total,
        );
    }

    let metrics = prkdb::prometheus_metrics::export_metrics();

    (
        StatusCode::OK,
        [("content-type", "text/plain; version=0.0.4")],
        metrics,
    )
}

async fn execute_collection_command(cmd: CollectionCommands) -> Result<Value> {
    match cmd {
        CollectionCommands::List => get_collections_list().await,
        CollectionCommands::Describe { name } => get_collection_description(&name).await,
        CollectionCommands::Count { name } => get_collection_count(&name).await,
        CollectionCommands::Data {
            name,
            limit,
            offset,
            filter,
            sort,
        } => get_collection_data(&name, limit, offset, filter, sort).await,
        CollectionCommands::Sample { name, limit } => {
            get_collection_data(&name, limit, 0, None, None).await
        }
        _ => Ok(serde_json::json!({
            "error": "This command is not supported via the HTTP API"
        })),
    }
}

// Helper functions to get data directly from storage
async fn get_collections_list() -> Result<Value> {
    let db = crate::database_manager::get_db_instance().await?;
    // The catalog's collections and `meta:col:` entries (KEY-01).
    let mut collections: std::collections::BTreeSet<String> =
        db.collection_names().await?.into_iter().collect();

    // Multi-raft nodes still store `name:id` keys (the catalog is not replicated yet), so
    // their collections are found by parsing keys.
    if db.partition_manager.is_some() {
        for (key, _) in database_manager::scan_storage().await? {
            if is_internal_metadata_key(&key) {
                continue;
            }

            if let Some(name) = logical_collection_name(&key) {
                collections.insert(name);
            }
        }
    }

    let collections_vec: Vec<String> = collections.into_iter().collect();

    Ok(json!({
        "collections": collections_vec,
        "total": collections_vec.len()
    }))
}

async fn get_collection_description(name: &str) -> Result<Value> {
    let db = crate::database_manager::get_db_instance().await?;
    let total_items = scan_collection_records(name).await?.len() as u64;
    let collections = db.list_collections().await?;
    if total_items == 0 && !collections.iter().any(|collection| collection == name) {
        return Err(anyhow::anyhow!("Collection '{}' not found", name));
    }
    let sample_output = get_collection_data(name, 5, 0, None, None).await?;
    let items = sample_output
        .get("data")
        .and_then(|data| data.as_array())
        .cloned()
        .unwrap_or_default();

    // Analyze schema from the items
    let schema_info = if !items.is_empty() {
        analyze_schema(&items)
    } else {
        json!({
            "fields": [],
            "primary_key": "Unknown",
            "constraints": []
        })
    };

    Ok(json!({
        "name": name,
        "total_items": total_items,
        "schema_info": schema_info,
        "sample_data": items
    }))
}

async fn get_collection_count(name: &str) -> Result<Value> {
    let count = scan_collection_records(name).await?.len() as u64;

    Ok(json!({
        "collection": name,
        "count": count
    }))
}

async fn get_collection_data(
    name: &str,
    limit: usize,
    offset: usize,
    filter: Option<String>,
    sort: Option<String>,
) -> Result<Value> {
    let data = scan_collection_records(name).await?;
    let mut collection_entries = Vec::new();

    for record in data {
        if let Ok(mut json_entry) = decode_stored_value(&record.value)
            .map(|value| enrich_collection_value(value, record.id_hint.as_deref()))
        {
            let full_key = std::str::from_utf8(&record.key)
                .map(ToString::to_string)
                .unwrap_or_else(|_| storage_key_display(&record));
            let key_part = record.id_hint.as_deref().unwrap_or("unknown").to_string();

            if let Some(obj) = json_entry.as_object_mut() {
                obj.insert("_key".to_string(), serde_json::Value::String(key_part));
                obj.insert(
                    "_full_key".to_string(),
                    serde_json::Value::String(full_key.clone()),
                );
                obj.insert(
                    "_collection".to_string(),
                    serde_json::Value::String(record.collection.clone()),
                );
            }
            collection_entries.push((full_key, json_entry));
        }
    }

    if collection_entries.is_empty() {
        return Ok(json!({
            "collection": name,
            "data": [],
            "total": 0,
            "limit": limit,
            "offset": offset,
            "returned": 0
        }));
    }

    // Apply filter if specified
    if let Some(filter_expr) = &filter {
        collection_entries = apply_simple_filter(collection_entries, filter_expr)?;
    }

    // Apply sort if specified
    if let Some(sort_field) = &sort {
        collection_entries = apply_simple_sort(collection_entries, sort_field)?;
    }

    let total = collection_entries.len();
    let mut items = Vec::new();
    let mut skipped = 0;

    for (_, item) in collection_entries {
        if skipped < offset {
            skipped += 1;
            continue;
        }

        if items.len() >= limit {
            break;
        }

        items.push(item);
    }

    Ok(json!({
        "collection": name,
        "data": items,
        "total": total,
        "limit": limit,
        "offset": offset,
        "returned": items.len()
    }))
}

async fn scan_collection_records(name: &str) -> Result<Vec<CollectionRecord>> {
    // Through the database's name-based API: a key-codec prefix scan of the collection
    // (KEY-01), never a parse of every stored key.
    let db = crate::database_manager::get_db_instance().await?;
    Ok(db
        .scan_collection_records(name)
        .await?
        .into_iter()
        .map(|record| CollectionRecord {
            key: record.key,
            collection: name.to_string(),
            id_hint: record.id_hint,
            value: record.value,
        })
        .collect())
}

fn storage_key_display(record: &CollectionRecord) -> String {
    match &record.id_hint {
        Some(id_hint) => format!("{}:{}", record.collection, id_hint),
        None => record.collection.clone(),
    }
}

fn json_value_matches_id(value: &Value, expected_id: &str) -> bool {
    value.get("id").and_then(json_scalar_to_string).as_deref() == Some(expected_id)
}

fn enrich_collection_value(mut value: Value, id_hint: Option<&str>) -> Value {
    if let (Some(id_hint), Some(object)) = (id_hint, value.as_object_mut()) {
        let needs_id = match object.get("id") {
            None | Some(Value::Null) => true,
            Some(Value::String(current)) => current.is_empty(),
            _ => false,
        };

        if needs_id {
            object.insert("id".to_string(), Value::String(id_hint.to_string()));
        }
    }

    value
}

fn json_scalar_to_string(value: &Value) -> Option<String> {
    match value {
        Value::String(value) => Some(value.clone()),
        Value::Number(value) => Some(value.to_string()),
        Value::Bool(value) => Some(value.to_string()),
        _ => None,
    }
}

/// Apply simple filter to collection entries
fn apply_simple_filter(
    entries: Vec<(String, serde_json::Value)>,
    filter_expr: &str,
) -> Result<Vec<(String, serde_json::Value)>> {
    // Simple filter format: "field=value" or "field!=value" or "field~value" (contains)
    let filtered = if let Some(eq_pos) = filter_expr.find("!=") {
        let (field, value) = filter_expr.split_at(eq_pos);
        let value = &value[2..]; // Skip "!="
        entries
            .into_iter()
            .filter(|(_, entry)| {
                entry
                    .get(field)
                    .and_then(|v| v.as_str())
                    .map(|s| s != value)
                    .unwrap_or(true)
            })
            .collect()
    } else if let Some(eq_pos) = filter_expr.find('=') {
        let (field, value) = filter_expr.split_at(eq_pos);
        let value = &value[1..]; // Skip "="
        entries
            .into_iter()
            .filter(|(_, entry)| {
                entry
                    .get(field)
                    .and_then(|v| v.as_str())
                    .map(|s| s == value)
                    .unwrap_or(false)
            })
            .collect()
    } else if let Some(tilde_pos) = filter_expr.find('~') {
        let (field, value) = filter_expr.split_at(tilde_pos);
        let value = &value[1..]; // Skip "~"
        entries
            .into_iter()
            .filter(|(_, entry)| {
                entry
                    .get(field)
                    .and_then(|v| v.as_str())
                    .map(|s| s.contains(value))
                    .unwrap_or(false)
            })
            .collect()
    } else {
        entries // No valid filter format, return all
    };

    Ok(filtered)
}

/// Apply simple sort to collection entries
fn apply_simple_sort(
    mut entries: Vec<(String, serde_json::Value)>,
    sort_field: &str,
) -> Result<Vec<(String, serde_json::Value)>> {
    let (field, descending) = if let Some(field) = sort_field.strip_suffix(":desc") {
        (field, true)
    } else if let Some(field) = sort_field.strip_suffix(":asc") {
        (field, false)
    } else {
        (sort_field, false) // Default to ascending
    };

    entries.sort_by(|(_, a), (_, b)| {
        let a_val = a.get(field);
        let b_val = b.get(field);

        let cmp = match (a_val, b_val) {
            (Some(a), Some(b)) => {
                // Try string comparison first
                if let (Some(a_str), Some(b_str)) = (a.as_str(), b.as_str()) {
                    a_str.cmp(b_str)
                }
                // Try number comparison
                else if let (Some(a_num), Some(b_num)) = (a.as_f64(), b.as_f64()) {
                    a_num
                        .partial_cmp(&b_num)
                        .unwrap_or(std::cmp::Ordering::Equal)
                }
                // Fallback to string representation
                else {
                    a.to_string().cmp(&b.to_string())
                }
            }
            (Some(_), None) => std::cmp::Ordering::Less, // Non-null values come first
            (None, Some(_)) => std::cmp::Ordering::Greater,
            (None, None) => std::cmp::Ordering::Equal,
        };

        if descending {
            cmp.reverse()
        } else {
            cmp
        }
    });

    Ok(entries)
}

fn analyze_schema(items: &[Value]) -> Value {
    if items.is_empty() {
        return json!({
            "fields": [],
            "primary_key": "Unknown",
            "constraints": []
        });
    }

    let mut all_fields = std::collections::HashSet::new();

    for item in items {
        if let Value::Object(obj) = item {
            for key in obj.keys() {
                all_fields.insert(key.clone());
            }
        }
    }

    let fields: Vec<String> = all_fields.into_iter().collect();
    let primary_key = fields.first().unwrap_or(&"id".to_string()).clone();

    json!({
        "fields": fields,
        "primary_key": primary_key,
        "constraints": [],
        "sample_count": items.len()
    })
}

fn decode_stored_value(value: &[u8]) -> Result<Value> {
    if let Ok(json_value) = serde_json::from_slice::<Value>(value) {
        return Ok(json_value);
    }

    collection::try_bincode_to_json(value)
}

async fn load_outbox_entries(db: &std::sync::Arc<prkdb::PrkDb>) -> Result<Vec<(String, Vec<u8>)>> {
    if let Some(pm) = &db.partition_manager {
        let mut entries = Vec::new();
        for partition_id in 0..pm.partition_count() {
            if let Some(storage) = pm.get_partition_storage(partition_id as u64) {
                let mut partition_entries = storage.outbox_list().await?;
                entries.append(&mut partition_entries);
            }
        }
        entries.sort_by(|left, right| left.0.cmp(&right.0));
        Ok(entries)
    } else {
        Ok(db.storage().outbox_list().await?)
    }
}

async fn flush_db_state(db: &prkdb::PrkDb) -> Result<()> {
    if let Some(pm) = &db.partition_manager {
        for partition_id in 0..pm.partition_count() {
            if let Some(storage) = pm.get_partition_storage(partition_id as u64) {
                storage.flush().await?;
            }
        }
    } else {
        db.storage().flush().await?;
    }

    Ok(())
}

fn extract_bearer_token(headers: &HeaderMap) -> Option<String> {
    headers
        .get(AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .map(|value| value.trim().to_string())
}

fn build_cors_layer(host: &str, port: u16) -> Result<CorsLayer> {
    let configured_origins = std::env::var("PRKDB_CORS_ORIGINS")
        .ok()
        .filter(|value| !value.trim().is_empty());

    let origins: Vec<axum::http::HeaderValue> = if let Some(value) = configured_origins {
        value
            .split(',')
            .map(|origin| origin.trim().parse())
            .collect::<std::result::Result<Vec<_>, _>>()?
    } else {
        let mut defaults = vec![
            format!("http://localhost:{port}").parse()?,
            format!("http://127.0.0.1:{port}").parse()?,
        ];

        if host != "127.0.0.1" && host != "localhost" && host != "0.0.0.0" {
            defaults.push(format!("http://{host}:{port}").parse()?);
        }

        defaults
    };

    Ok(CorsLayer::new()
        .allow_origin(AllowOrigin::list(origins))
        .allow_methods([Method::GET, Method::PUT, Method::DELETE])
        .allow_headers([ACCEPT, AUTHORIZATION, CONTENT_TYPE]))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outbound_peer_identity_uses_the_listener_credentials_and_domain() {
        let dir = tempfile::tempdir().unwrap();
        let paths = crate::tls::TlsPaths {
            cert: dir.path().join("cert"),
            key: dir.path().join("key"),
            client_ca: Some(dir.path().join("ca")),
        };
        let host = "node.example";
        assert!(peer_client_tls(None, true, host).unwrap().is_none());
        assert!(peer_client_tls(Some(&paths), false, host)
            .unwrap()
            .is_none());
        assert!(peer_client_tls(Some(&paths), true, host).is_err());
        std::fs::write(&paths.cert, b"certificate").unwrap();
        std::fs::write(&paths.key, b"private key").unwrap();
        std::fs::write(paths.client_ca.as_ref().unwrap(), b"peer CA").unwrap();
        let peer = peer_client_tls(Some(&paths), true, host).unwrap().unwrap();
        assert_eq!(peer.cert_pem, b"certificate");
        assert_eq!(peer.key_pem, b"private key");
        assert_eq!(peer.ca_pem, b"peer CA");
        assert_eq!(peer.domain, host);
    }

    #[test]
    fn binary_storage_key_display_uses_the_collection_and_optional_hint() {
        let mut record = CollectionRecord {
            key: vec![0xff],
            collection: "users".into(),
            id_hint: Some("1".into()),
            value: vec![],
        };
        assert_eq!(storage_key_display(&record), "users:1");
        record.id_hint = None;
        assert_eq!(storage_key_display(&record), "users");
    }

    #[tokio::test]
    async fn grpc_failure_propagates_and_drops_http_serving() {
        let http_dropped = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let stop_called = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        struct Serving(std::sync::Arc<std::sync::atomic::AtomicBool>);
        impl Drop for Serving {
            fn drop(&mut self) {
                self.0.store(true, std::sync::atomic::Ordering::SeqCst);
            }
        }
        let serving = Serving(http_dropped.clone());
        let http = async move {
            let _serving = serving;
            std::future::pending::<Result<()>>().await
        };
        let stopped = stop_called.clone();
        let error = supervise_servers(
            http,
            async { anyhow::bail!("gRPC transport failed") },
            std::future::pending(),
            move || stopped.store(true, std::sync::atomic::Ordering::SeqCst),
        )
        .await
        .unwrap_err();
        assert!(format!("{error:#}").contains("gRPC transport failed"));
        assert!(http_dropped.load(std::sync::atomic::Ordering::SeqCst));
        assert!(stop_called.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[tokio::test]
    async fn shutdown_signals_and_waits_for_both_transports() {
        let http_finished = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let grpc_finished = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
        let http_done = http_finished.clone();
        let grpc_done = grpc_finished.clone();
        let (shutdown_tx, shutdown_rx) = tokio::sync::watch::channel(false);
        let mut http_shutdown = shutdown_rx.clone();
        let mut grpc_shutdown = shutdown_rx;
        let http = async move {
            http_shutdown.changed().await.unwrap();
            assert!(*http_shutdown.borrow());
            http_done.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        };
        let grpc = async move {
            grpc_shutdown.changed().await.unwrap();
            assert!(*grpc_shutdown.borrow());
            grpc_done.store(true, std::sync::atomic::Ordering::SeqCst);
            Ok(())
        };
        supervise_servers(http, grpc, std::future::ready(()), move || {
            shutdown_tx.send_replace(true);
        })
        .await
        .unwrap();
        assert!(http_finished.load(std::sync::atomic::Ordering::SeqCst));
        assert!(grpc_finished.load(std::sync::atomic::Ordering::SeqCst));
    }

    #[test]
    fn parse_node_address_overrides_normalizes_bare_addresses() {
        let overrides =
            parse_node_address_overrides(Some("2=db-2.example.com:18081,3=http://db-3:18082"))
                .unwrap();

        assert_eq!(
            overrides.get(&2).map(String::as_str),
            Some("http://db-2.example.com:18081")
        );
        assert_eq!(
            overrides.get(&3).map(String::as_str),
            Some("http://db-3:18082")
        );
    }

    #[test]
    fn advertised_http_defaults_follow_tls_without_rewriting_overrides() {
        for (tls, explicit, expected) in [
            (false, None, "http://node.example:8080"),
            (true, None, "https://node.example:8080"),
            (true, Some("http://proxy:80"), "http://proxy:80"),
            (true, Some("proxy:80"), "http://proxy:80"),
            (false, Some("https://proxy:443"), "https://proxy:443"),
        ] {
            let address = resolve_advertised_http_address("node.example", 8080, explicit, tls);
            assert_eq!(address.unwrap().as_deref(), Some(expected));
        }
        for host in ["0.0.0.0", "::", "[::]"] {
            for tls in [false, true] {
                assert_eq!(
                    resolve_advertised_http_address(host, 8080, None, tls).unwrap(),
                    None
                );
            }
        }
    }

    #[test]
    fn build_advertised_node_addresses_uses_peer_overrides() {
        let peers = vec![(2, "127.0.0.1:50052".parse().unwrap())];
        let overrides = parse_node_address_overrides(Some("2=db-2.example.com:18081")).unwrap();

        let addresses =
            build_advertised_node_addresses(1, "http://db-1.example.com:18080", &peers, &overrides);

        assert_eq!(
            addresses.get(&1).map(String::as_str),
            Some("http://db-1.example.com:18080")
        );
        assert_eq!(
            addresses.get(&2).map(String::as_str),
            Some("http://db-2.example.com:18081")
        );
    }

    #[test]
    fn build_peer_http_addresses_requires_explicit_peer_urls() {
        let peers = vec![(2, "127.0.0.1:50052".parse().unwrap())];

        let addresses = build_peer_http_addresses(
            1,
            Some("http://db-1.example.com:8080"),
            &peers,
            &HashMap::new(),
        )
        .unwrap();

        assert_eq!(
            addresses.get(&1).map(String::as_str),
            Some("http://db-1.example.com:8080")
        );
        assert!(!addresses.contains_key(&2));
    }

    #[test]
    fn leader_id_from_error_prefers_typed_not_leader_errors() {
        let err = PrkdbError::Storage(StorageError::NotLeader { leader_id: Some(7) });
        assert_eq!(leader_id_from_error(&err), Some(7));
    }

    #[test]
    fn leader_id_from_error_supports_legacy_string_errors() {
        let err = PrkdbError::Storage(StorageError::Internal(
            "ReadIndex failed (not leader?): Not leader. Leader is Some(9)".to_string(),
        ));
        assert_eq!(leader_id_from_error(&err), Some(9));
    }
}
