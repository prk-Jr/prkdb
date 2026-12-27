use prkdb_proto::raft::prk_db_service_client::PrkDbServiceClient;
use prkdb_proto::raft::MetadataRequest;
use prkdb_storage_sled::SledAdapter;
use prkdb_types::storage::StorageAdapter;
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::path::Path;
use std::process::Command;
use std::time::Duration;

#[path = "common/server.rs"]
pub mod server;
use server::ServerProcess;

#[derive(Clone, Copy, Default)]
enum SeedMode {
    #[default]
    None,
    TypedUserRecord,
}

#[derive(Default)]
struct TestServerConfig {
    host: String,
    prometheus: bool,
    advertised_grpc_addr: Option<String>,
    seed_mode: SeedMode,
}

struct TestServer {
    _process: ServerProcess,
    http_port: u16,
    grpc_port: u16,
}

impl TestServer {
    async fn start(prometheus: bool) -> Self {
        Self::start_with_config(TestServerConfig {
            host: "127.0.0.1".to_string(),
            prometheus,
            ..Default::default()
        })
        .await
    }

    async fn start_with_config(config: TestServerConfig) -> Self {
        let temp_dir = tempfile::tempdir().unwrap();
        let db_path = temp_dir.path().join("db");

        if matches!(config.seed_mode, SeedMode::TypedUserRecord) {
            seed_typed_user_record(&db_path).await;
        }

        tokio::time::timeout(Duration::from_secs(4), async {
            let mut process = ServerProcess::spawn_command(config.command(&db_path), temp_dir);
            let listening = process.listening().await.expect("server listening record");
            // Wildcard listeners are reached via loopback, even when metadata
            // advertises an entirely different endpoint.
            let http_port = listening.http_address.port();
            let grpc_port = listening.grpc_address.port();
            let health = reqwest::get(format!("http://127.0.0.1:{http_port}/health"))
                .await
                .expect("HTTP health request");
            assert!(health.status().is_success());
            let mut grpc = PrkDbServiceClient::connect(format!("http://127.0.0.1:{grpc_port}"))
                .await
                .expect("gRPC endpoint");
            grpc.metadata(MetadataRequest { topics: vec![] })
                .await
                .expect("gRPC metadata request");
            Self {
                _process: process,
                http_port,
                grpc_port,
            }
        })
        .await
        .expect("both protocols must serve within four seconds of launch")
    }
}

impl TestServerConfig {
    fn command(&self, db_path: &Path) -> Command {
        let mut command = ServerProcess::command(db_path, &self.host);
        command.args(["--port", "0", "--grpc-port", "0"]);
        if self.prometheus {
            command.arg("--prometheus");
        }

        if let Some(advertised_grpc_addr) = &self.advertised_grpc_addr {
            command.env("PRKDB_ADVERTISED_GRPC_ADDR", advertised_grpc_addr);
        }

        command
    }
}

#[test]
fn http_fixture_leaves_both_ports_to_the_child() {
    let config = TestServerConfig {
        host: "127.0.0.1".to_string(),
        ..Default::default()
    };
    let command = config.command(Path::new("db"));
    let args: Vec<_> = command.get_args().collect();
    for flag in ["--port", "--grpc-port"] {
        let index = args.iter().position(|arg| *arg == flag).unwrap();
        assert_eq!(args[index + 1], "0", "{flag} must be bound by the server");
    }
}

#[derive(Serialize, Deserialize, Clone, Debug)]
struct TypedUserRecord {
    id: String,
    name: String,
}

/// A typed collection persisted as `user`, as a `#[collection(name = "user")]` derive
/// would declare it.
impl prkdb_types::collection::Collection for TypedUserRecord {
    type Id = String;
    fn id(&self) -> &String {
        &self.id
    }
    fn persisted_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("user")
    }
}

/// Seeds one record through the typed API (`CollectionHandle`: the key codec, the
/// collection catalog and a bincode value), plus an internal metadata key the HTTP
/// listing must hide.
async fn seed_typed_user_record(db_path: &Path) {
    let storage = SledAdapter::open(db_path).unwrap();
    storage
        .put(b"__prkdb_metadata:collection:internal", b"ignore-me")
        .await
        .unwrap();
    let db = prkdb::PrkDb::builder()
        .with_storage(storage)
        .build()
        .unwrap();
    db.collection::<TypedUserRecord>()
        .put(TypedUserRecord {
            id: "1".to_string(),
            name: "Ada Lovelace".to_string(),
        })
        .await
        .unwrap();
    db.storage().flush().await.unwrap();
}

#[tokio::test]
async fn test_http_can_get_item_by_id_and_report_count() {
    let server = TestServer::start(false).await;
    let client = reqwest::Client::new();
    let base_url = format!("http://127.0.0.1:{}", server.http_port);

    let put_response = client
        .put(format!("{base_url}/collections/users/data"))
        .json(&serde_json::json!({
            "id": "1",
            "name": "Ada Lovelace"
        }))
        .send()
        .await
        .unwrap();

    assert_eq!(put_response.status(), StatusCode::OK);

    let page: Value = client
        .get(format!(
            "{base_url}/collections/users/data?limit=1&offset=0"
        ))
        .send()
        .await
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(page["success"], true, "{page}");
    let listing = &page["data"];
    assert_eq!(listing["collection"], "users");
    assert_eq!(listing["total"], 1);
    assert_eq!(listing["returned"], 1);
    assert_eq!(listing["limit"], 1);
    assert_eq!(listing["data"][0]["name"], "Ada Lovelace");
    assert_eq!(listing["data"][0]["_collection"], "users");

    let item_response = client
        .get(format!("{base_url}/collections/users/data/1"))
        .send()
        .await
        .unwrap();

    assert_eq!(item_response.status(), StatusCode::OK);
    let item_body: Value = item_response.json().await.unwrap();
    assert_eq!(item_body["success"], true);
    assert_eq!(item_body["data"]["id"], "1");
    assert_eq!(item_body["data"]["name"], "Ada Lovelace");

    let count_response = client
        .get(format!("{base_url}/collections/users/count"))
        .send()
        .await
        .unwrap();

    assert_eq!(count_response.status(), StatusCode::OK);
    let count_body: Value = count_response.json().await.unwrap();
    assert_eq!(count_body["success"], true);
    assert_eq!(count_body["data"]["count"], 1);
}

#[tokio::test]
async fn test_http_root_reports_current_package_version() {
    let server = TestServer::start(false).await;
    let response = reqwest::get(format!("http://127.0.0.1:{}/", server.http_port))
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);

    let body: Value = response.json().await.unwrap();
    assert_eq!(body["name"], "PrkDB HTTP API");
    assert_eq!(body["version"], env!("CARGO_PKG_VERSION"));
}

#[tokio::test]
async fn test_http_supports_typed_collection_keys_and_filters_internal_metadata() {
    let server = TestServer::start_with_config(TestServerConfig {
        host: "127.0.0.1".to_string(),
        seed_mode: SeedMode::TypedUserRecord,
        ..Default::default()
    })
    .await;
    let client = reqwest::Client::new();
    let base_url = format!("http://127.0.0.1:{}", server.http_port);

    let collections_response = client
        .get(format!("{base_url}/collections"))
        .send()
        .await
        .unwrap();
    assert_eq!(collections_response.status(), StatusCode::OK);
    let collections_body: Value = collections_response.json().await.unwrap();
    let collections = collections_body["data"]["collections"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|value| value.as_str())
        .collect::<Vec<_>>();
    assert!(collections.contains(&"user"), "{collections:?}");
    assert!(!collections.contains(&"__prkdb_metadata"));

    let item_response = client
        .get(format!("{base_url}/collections/user/data/1"))
        .send()
        .await
        .unwrap();
    assert_eq!(item_response.status(), StatusCode::OK);
    let item_body: Value = item_response.json().await.unwrap();
    assert_eq!(item_body["success"], true);
    assert_eq!(item_body["data"]["id"], "1");
    assert_eq!(item_body["data"]["name"], "Ada Lovelace");

    let count_response = client
        .get(format!("{base_url}/collections/user/count"))
        .send()
        .await
        .unwrap();
    assert_eq!(count_response.status(), StatusCode::OK);
    let count_body: Value = count_response.json().await.unwrap();
    assert_eq!(count_body["data"]["count"], 1);
}

#[tokio::test]
async fn test_metadata_uses_explicit_advertised_grpc_address() {
    let advertised_grpc_addr = "http://advertised.example:50051".to_string();

    let server = TestServer::start_with_config(TestServerConfig {
        host: "0.0.0.0".to_string(),
        advertised_grpc_addr: Some(advertised_grpc_addr.clone()),
        ..Default::default()
    })
    .await;

    let mut client = PrkDbServiceClient::connect(format!("http://127.0.0.1:{}", server.grpc_port))
        .await
        .unwrap();
    let metadata = client
        .metadata(tonic::Request::new(MetadataRequest { topics: vec![] }))
        .await
        .unwrap()
        .into_inner();

    assert_eq!(metadata.nodes.len(), 1);
    assert_eq!(metadata.nodes[0].address, advertised_grpc_addr);
    assert!(!metadata.nodes[0].address.contains("0.0.0.0"));
}

#[tokio::test]
async fn test_metrics_endpoint_exports_prometheus_registry() {
    let server = TestServer::start(true).await;
    let body = reqwest::get(format!("http://127.0.0.1:{}/metrics", server.http_port))
        .await
        .unwrap()
        .text()
        .await
        .unwrap();

    assert!(
        body.contains("prkdb_up"),
        "expected real Prometheus metrics"
    );
    assert!(
        !body.contains("prkdb_requests_total"),
        "placeholder HTTP metrics should not be exposed anymore"
    );
}

#[tokio::test]
async fn json_startup_keeps_log_filter_output_on_stderr_and_advertises_plain_http() {
    let dir = tempfile::tempdir().unwrap();
    let mut command = ServerProcess::command(dir.path(), "127.0.0.1");
    command
        .args(["--port", "0", "--grpc-port", "0"])
        .env("RUST_LOG", "info");
    let mut server = ServerProcess::spawn_command(command, dir);
    let listening = server.listening().await.unwrap();
    server.stop();
    let stderr = server.stderr();
    let expected = format!("http://{}", listening.http_address);
    assert!(
        stderr
            .lines()
            .any(|line| line.contains("Peer HTTP addresses:") && line.contains(&expected)),
        "{}",
        server.diagnostics()
    );
    assert!(!server.stdout().contains("Peer HTTP addresses:"));
}
