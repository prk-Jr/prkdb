use prkdb_proto::raft::prk_db_service_client::PrkDbServiceClient;
use prkdb_proto::raft::MetadataRequest;
use prkdb_storage_sled::SledAdapter;
use prkdb_types::storage::StorageAdapter;
use reqwest::StatusCode;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::net::TcpListener;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;
use tempfile::TempDir;
use tokio::time::sleep;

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
    process: Child,
    http_port: u16,
    grpc_port: u16,
    _temp_dir: TempDir,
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
        // Serialize startup across concurrent tests in this binary so ephemeral port
        // reservations cannot collide between `drop` and child `bind`.
        static STARTUP: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());
        let _startup = STARTUP.lock().await;

        let binary_path = env!("CARGO_BIN_EXE_prkdb-cli");

        for attempt in 1..=3 {
            let bind_host = &config.host;
            let http_reservation =
                TcpListener::bind(format!("{bind_host}:0")).expect("bind ephemeral HTTP port");
            let grpc_reservation =
                TcpListener::bind(format!("{bind_host}:0")).expect("bind ephemeral gRPC port");
            let http_port = http_reservation.local_addr().unwrap().port();
            let grpc_port = grpc_reservation.local_addr().unwrap().port();
            let temp_dir = tempfile::tempdir().unwrap();
            let db_path = temp_dir.path().join("db");

            if matches!(config.seed_mode, SeedMode::TypedUserRecord) {
                seed_typed_user_record(&db_path).await;
            }

            let mut command = Command::new(binary_path);
            command
                .arg("--database")
                .arg(&db_path)
                .arg("serve")
                .arg("--host")
                .arg(&config.host)
                .arg("--port")
                .arg(http_port.to_string())
                .arg("--grpc-port")
                .arg(grpc_port.to_string())
                // These tests exercise the HTTP API itself, not authorization, which has its
                // own suite in http_authz.rs. Since Task 1 the server refuses to start with
                // no principals, so the opt-out has to be explicit here.
                .arg("--allow-anonymous")
                .stdout(Stdio::inherit())
                .stderr(Stdio::inherit());

            if config.prometheus {
                command.arg("--prometheus");
            }

            if let Some(advertised_grpc_addr) = config.advertised_grpc_addr.as_ref() {
                command.env("PRKDB_ADVERTISED_GRPC_ADDR", advertised_grpc_addr);
            }

            drop((http_reservation, grpc_reservation));
            let child = command.spawn().expect("failed to spawn prkdb-cli");
            // Own the child immediately so Drop kills/reaps it on retry or panic.
            let mut server = Self {
                process: child,
                http_port,
                grpc_port,
                _temp_dir: temp_dir,
            };

            let client = reqwest::Client::new();
            let health_url = format!("http://127.0.0.1:{http_port}/health");
            let grpc_url = format!("http://127.0.0.1:{grpc_port}");

            // Allow 20s under CI/mutation contention; break early if the child exited
            // (e.g. an external process claimed a port between drop and bind).
            for _ in 0..200 {
                if let Ok(Some(status)) = server.process.try_wait() {
                    eprintln!(
                        "prkdb-cli exited early during startup (attempt {attempt}/3): {status}"
                    );
                    break;
                }
                let http_ready = match client.get(&health_url).send().await {
                    Ok(response) => response.status().is_success(),
                    Err(_) => false,
                };
                let grpc_ready = match PrkDbServiceClient::connect(grpc_url.clone()).await {
                    Ok(mut grpc_client) => grpc_client
                        .metadata(tonic::Request::new(MetadataRequest { topics: vec![] }))
                        .await
                        .is_ok(),
                    Err(_) => false,
                };

                if http_ready && grpc_ready {
                    return server;
                }
                sleep(Duration::from_millis(100)).await;
            }
        }

        panic!("server failed to start after 3 attempts");
    }
}

impl Drop for TestServer {
    fn drop(&mut self) {
        let _ = self.process.kill();
        let _ = self.process.wait();
    }
}

fn reserve_local_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

#[derive(Serialize, Deserialize)]
struct TypedUserRecord {
    id: String,
    name: String,
}

async fn seed_typed_user_record(db_path: &Path) {
    let key = typed_collection_key("my_app::User", "1");
    let value = bincode::serde::encode_to_vec(
        &TypedUserRecord {
            id: "1".to_string(),
            name: "Ada Lovelace".to_string(),
        },
        bincode::config::standard(),
    )
    .unwrap();

    let storage = SledAdapter::open(db_path).unwrap();
    storage
        .put(b"__prkdb_metadata:collection:internal", b"ignore-me")
        .await
        .unwrap();
    storage.put(&key, &value).await.unwrap();
}

fn typed_collection_key(type_name: &str, id: &str) -> Vec<u8> {
    let mut key = type_name.as_bytes().to_vec();
    key.push(b':');
    let id_bytes =
        bincode::serde::encode_to_vec(id.to_string(), bincode::config::standard()).unwrap();
    key.extend_from_slice(&id_bytes);
    key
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
    assert!(collections.contains(&"User"));
    assert!(!collections.contains(&"__prkdb_metadata"));

    let item_response = client
        .get(format!("{base_url}/collections/User/data/1"))
        .send()
        .await
        .unwrap();
    assert_eq!(item_response.status(), StatusCode::OK);
    let item_body: Value = item_response.json().await.unwrap();
    assert_eq!(item_body["success"], true);
    assert_eq!(item_body["data"]["id"], "1");
    assert_eq!(item_body["data"]["name"], "Ada Lovelace");

    let count_response = client
        .get(format!("{base_url}/collections/User/count"))
        .send()
        .await
        .unwrap();
    assert_eq!(count_response.status(), StatusCode::OK);
    let count_body: Value = count_response.json().await.unwrap();
    assert_eq!(count_body["data"]["count"], 1);
}

#[tokio::test]
async fn test_metadata_uses_explicit_advertised_grpc_address() {
    let advertised_grpc_addr = format!("http://127.0.0.1:{}", reserve_local_port());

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
