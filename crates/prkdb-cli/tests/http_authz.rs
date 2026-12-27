//! HTTP authorization, end to end against the built binary.
//!
//! Regression guard for the HTTP half of spec S-01, where `PUT /collections/:name/data`
//! and `DELETE /collections/:name/data/:id` were reachable with no credential at all.

use std::process::Command;
use std::time::Duration;

#[path = "common/server.rs"]
pub mod server;
use server::ServerProcess;

const BOOTSTRAP: &str = "test-bootstrap-credential";

struct Server {
    _process: ServerProcess,
    base: String,
}

fn authz_command(dir: &std::path::Path) -> Command {
    // ServerProcess::command enables anonymous access, which would invalidate
    // the default-deny tests. Only the explicit escape-hatch case may opt in.
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_prkdb-cli"));
    cmd.arg("--database")
        .arg(dir)
        .args([
            "--format",
            "json",
            "serve",
            "--host",
            "127.0.0.1",
            "--port",
            "0",
            "--grpc-port",
            "0",
        ])
        .env_remove("PRKDB_BOOTSTRAP_TOKEN")
        .env_remove("PRKDB_ADMIN_TOKEN")
        .env_remove("PRKDB_WS_TOKEN")
        .env_remove("PRKDB_CLUSTER_SECRET")
        .env_remove("PRKDB_ADVERTISED_GRPC_ADDR")
        .env_remove("PRKDB_ADVERTISED_HTTP_ADDR")
        .env_remove("PRKDB_PEER_ADVERTISED_GRPC_ADDRS")
        .env_remove("PRKDB_PEER_HTTP_ADDRS")
        .env_remove("RUST_LOG");
    cmd
}

#[test]
fn authz_fixture_uses_server_owned_ports_and_defaults_to_protected() {
    let cmd = authz_command(std::path::Path::new("db"));
    let args: Vec<_> = cmd.get_args().collect();
    for flag in ["--port", "--grpc-port"] {
        let index = args.iter().position(|arg| *arg == flag).unwrap();
        assert_eq!(args[index + 1], "0");
    }
    assert!(!args.iter().any(|arg| *arg == "--allow-anonymous"));
}

/// Returns None only for the explicit no-principals refusal.
fn spawn(bootstrap: Option<&str>, extra: &[&str]) -> Option<Server> {
    spawn_seeded(bootstrap, extra, &[])
}

/// As [`spawn`], but writes `seed` principals into the data directory first.
///
/// Possible only because principals are now persisted through the storage layer: before
/// that, the sole way to obtain one was `PRKDB_BOOTSTRAP_TOKEN`, which always mints an
/// admin — so a principal with *insufficient* authority could not be constructed at all,
/// and 403 was untestable.
fn spawn_seeded(
    bootstrap: Option<&str>,
    extra: &[&str],
    seed: &[prkdb::authz::Principal],
) -> Option<Server> {
    let directory = tempfile::tempdir().expect("unique authz database");
    let dir = directory.path();
    if !seed.is_empty() {
        // Seed through the same adapter `prkdb-cli serve` opens in single-node mode.
        // Seeding with `with_data_dir` instead builds a WAL adapter over the same path —
        // a different store entirely, so the server would find nothing and the test would
        // fail for a reason that has nothing to do with authorization.
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .expect("test runtime");
        runtime.block_on(async {
            let storage = prkdb_storage_sled::SledAdapter::open(dir.to_str().unwrap())
                .expect("open the data directory to seed principals");
            let store = prkdb::authz::PrincipalStore::new();

            // Seed the bootstrap admin too. `bootstrap_admin` refuses once any principal
            // exists, so a server started against a pre-seeded directory never mints one —
            // and a test that then authenticates with BOOTSTRAP gets 401 for a reason that
            // has nothing to do with what it is testing.
            if let Some(token) = bootstrap {
                store
                    .persist(&storage, prkdb::authz::Principal::admin("bootstrap", token))
                    .await
                    .expect("seed the bootstrap admin");
            }

            for principal in seed {
                store
                    .persist(&storage, principal.clone())
                    .await
                    .expect("seed a principal");
            }
        });
    }

    let mut cmd = authz_command(dir);
    cmd.args(extra);
    if let Some(token) = bootstrap {
        cmd.env("PRKDB_BOOTSTRAP_TOKEN", token);
    }

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("startup runtime");
    let mut process = ServerProcess::spawn_command(cmd, directory);
    let base = runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(20), async {
            let listening = match process.listening().await {
                Ok(record) => record,
                Err(error) => {
                    let status = process
                        .wait_for_exit()
                        .await
                        .unwrap_or_else(|reason| panic!("{error}\n{reason}"));
                    assert!(
                        bootstrap.is_none()
                            && seed.is_empty()
                            && !status.success()
                            && process.stdout().is_empty()
                            && process.stderr().contains("No principals are configured."),
                        "unexpected CLI startup failure ({status}): {error}\n{}",
                        process.diagnostics()
                    );
                    return None;
                }
            };
            assert!(listening.http_address.ip().is_loopback());
            assert_ne!(listening.http_address.port(), 0);
            assert_ne!(listening.grpc_address.port(), 0);
            let base = format!("http://{}", listening.http_address);
            let health = reqwest::get(format!("{base}/health"))
                .await
                .unwrap_or_else(|err| {
                    panic!("health request failed: {err}\n{}", process.diagnostics())
                });
            assert!(
                health.status().is_success(),
                "health returned {}\n{}",
                health.status(),
                process.diagnostics()
            );
            Some(base)
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "server did not become healthy within 20s\n{}",
                process.diagnostics()
            )
        })
    })?;
    Some(Server {
        _process: process,
        base,
    })
}

fn client() -> reqwest::blocking::Client {
    reqwest::blocking::Client::builder()
        .timeout(Duration::from_secs(10))
        .build()
        .expect("building a blocking HTTP client cannot fail")
}

/// The whole point of S-01: an unauthenticated write must not succeed.
#[test]
fn rejects_a_write_with_no_credential() {
    let Some(srv) = spawn(Some(BOOTSTRAP), &[]) else {
        panic!("server with a bootstrap credential must start");
    };

    let resp = client()
        .put(format!("{}/collections/users/data", srv.base))
        .json(&serde_json::json!({"id": "1", "name": "Alice"}))
        .send()
        .expect("the request must reach the server");
    assert_eq!(
        resp.status(),
        401,
        "an unauthenticated write must be rejected"
    );
}

#[test]
fn rejects_an_unknown_credential() {
    let Some(srv) = spawn(Some(BOOTSTRAP), &[]) else {
        panic!("server must start");
    };

    let resp = client()
        .put(format!("{}/collections/users/data", srv.base))
        .bearer_auth("not-a-real-credential")
        .json(&serde_json::json!({"id": "1"}))
        .send()
        .expect("the request must reach the server");
    assert_eq!(resp.status(), 401, "an unknown credential must be rejected");
}

/// The bootstrap principal holds Admin on `*`, so it may write.
#[test]
fn accepts_the_bootstrap_credential() {
    let Some(srv) = spawn(Some(BOOTSTRAP), &[]) else {
        panic!("server must start");
    };

    let resp = client()
        .get(format!("{}/collections", srv.base))
        .bearer_auth(BOOTSTRAP)
        .send()
        .expect("the request must reach the server");
    assert!(
        resp.status().is_success(),
        "the admin credential must be accepted, got {}",
        resp.status()
    );
}

/// Orchestrators probe these before any client could hold a credential.
#[test]
fn probe_endpoints_stay_public() {
    let Some(srv) = spawn(Some(BOOTSTRAP), &[]) else {
        panic!("server must start");
    };

    let resp = client()
        .get(format!("{}/health", srv.base))
        .send()
        .expect("the request must reach the server");
    assert!(
        resp.status().is_success(),
        "/health must stay reachable without credentials, got {}",
        resp.status()
    );
}

/// Refusing to start unprotected is what stops S-01 recurring by omission.
#[test]
fn refuses_to_start_without_principals() {
    assert!(
        spawn(None, &[]).is_none(),
        "serving with no principals and no --allow-anonymous must abort"
    );
}

/// The escape hatch still exists, and is explicit.
#[test]
fn allow_anonymous_serves_without_credentials() {
    let Some(mut srv) = spawn(None, &["--allow-anonymous"]) else {
        panic!("--allow-anonymous must start");
    };

    let resp = client()
        .get(format!("{}/collections", srv.base))
        .send()
        .expect("the request must reach the server");
    assert!(
        resp.status().is_success(),
        "--allow-anonymous must serve without a credential, got {}",
        resp.status()
    );
    srv._process.stop();
    assert!(
        !srv._process.stderr().contains("Loaded 0 principal(s)"),
        "{}",
        srv._process.diagnostics()
    );
}

/// A valid credential without the right grant must get **403, not 401**.
///
/// The distinction is not cosmetic. 401 tells a client "your credential was not
/// recognised", which invites it to retry with different credentials or re-authenticate;
/// 403 tells it "you are who you say, and it is not enough". Collapsing the two makes a
/// permission bug look like an authentication bug and sends operators looking in the
/// wrong place.
#[test]
fn a_known_credential_without_the_grant_gets_403() {
    use prkdb::authz::{Grant, Permission, Principal};

    let reader = Principal::new(
        "reader",
        "reader-credential",
        vec![Grant::new("users", Permission::Read)],
    );

    let Some(srv) = spawn_seeded(Some(BOOTSTRAP), &[], std::slice::from_ref(&reader)) else {
        panic!("server must start");
    };

    // A read this principal *is* granted must succeed, or the 403 below could just as
    // well mean the credential was never loaded.
    let resp = client()
        .get(format!("{}/collections/users/data", srv.base))
        .bearer_auth("reader-credential")
        .send()
        .expect("the request must reach the server");
    assert!(
        resp.status().is_success(),
        "the seeded principal must be recognised and permitted to read; got {}",
        resp.status()
    );

    // The write it is not granted must be refused as a permission failure.
    let resp = client()
        .put(format!("{}/collections/users/data", srv.base))
        .bearer_auth("reader-credential")
        .json(&serde_json::json!({"id": "1", "name": "Alice"}))
        .send()
        .expect("the request must reach the server");
    assert_eq!(
        resp.status(),
        403,
        "a recognised principal lacking Write must get 403, not {}",
        resp.status()
    );
}

/// Principals seeded into a data directory are still there when the server opens it.
///
/// The end-to-end counterpart of `authz_persistence.rs`: that file proves the store round
/// trips, this proves the shipped binary actually loads it at startup.
#[test]
fn the_server_loads_persisted_principals_at_startup() {
    use prkdb::authz::Principal;

    let admin = Principal::admin("seeded-admin", "seeded-admin-credential");
    let Some(mut srv) = spawn_seeded(Some(BOOTSTRAP), &[], std::slice::from_ref(&admin)) else {
        panic!("server must start");
    };

    let resp = client()
        .put(format!("{}/collections/users/data", srv.base))
        .bearer_auth("seeded-admin-credential")
        .json(&serde_json::json!({"id": "1", "name": "Alice"}))
        .send()
        .expect("the request must reach the server");
    assert!(
        resp.status().is_success(),
        "a principal persisted before startup must authenticate afterwards; got {}",
        resp.status()
    );
    srv._process.stop();
    assert!(
        srv._process
            .stderr()
            .contains("Loaded 2 principal(s) from storage"),
        "{}",
        srv._process.diagnostics()
    );
}

// ── Principal administration ─────────────────────────────────────────────────
//
// Until these routes existed the only principal obtainable was the bootstrap admin, so
// there was no way to add a user, narrow a grant, or revoke a leaked credential without
// stopping the process. A credential that cannot be revoked without downtime does not get
// revoked promptly.

/// The property the acceptance criteria ask for: revocation without a restart.
#[test]
fn revoking_a_principal_takes_effect_without_a_restart() {
    let Some(srv) = spawn(Some(BOOTSTRAP), &[]) else {
        panic!("server must start");
    };

    // Create a principal through the API.
    let resp = client()
        .put(format!("{}/admin/principals", srv.base))
        .bearer_auth(BOOTSTRAP)
        .json(&serde_json::json!({
            "name": "temp",
            "credential": "temp-credential",
            "grants": [{"collection": "users", "permission": "write"}]
        }))
        .send()
        .expect("request");
    assert_eq!(resp.status(), 201, "creating a principal must succeed");

    // It works immediately, on the same running process.
    let resp = client()
        .put(format!("{}/collections/users/data", srv.base))
        .bearer_auth("temp-credential")
        .json(&serde_json::json!({"id": "1", "name": "Alice"}))
        .send()
        .expect("request");
    assert!(
        resp.status().is_success(),
        "a newly created principal must authenticate without a restart; got {}",
        resp.status()
    );

    // Revoke it.
    let resp = client()
        .delete(format!("{}/admin/principals/temp", srv.base))
        .bearer_auth(BOOTSTRAP)
        .send()
        .expect("request");
    assert_eq!(resp.status(), 200, "revocation must succeed");

    // And it stops working immediately — same process, no restart.
    let resp = client()
        .put(format!("{}/collections/users/data", srv.base))
        .bearer_auth("temp-credential")
        .json(&serde_json::json!({"id": "2", "name": "Bob"}))
        .send()
        .expect("request");
    assert_eq!(
        resp.status(),
        401,
        "a revoked credential must stop working at once, not at the next restart"
    );
}

/// Principal management requires Admin, not merely "some grant".
///
/// `required_permission` maps GET to Read and PUT to Write, so without an explicit rule
/// any principal holding Read on one collection could enumerate credentials, and any
/// holding Write could mint an admin — privilege escalation in a single call.
#[test]
fn principal_administration_requires_admin() {
    use prkdb::authz::{Grant, Permission, Principal};

    let writer = Principal::new(
        "writer",
        "writer-credential",
        vec![Grant::new("users", Permission::Write)],
    );
    let Some(srv) = spawn_seeded(Some(BOOTSTRAP), &[], std::slice::from_ref(&writer)) else {
        panic!("server must start");
    };

    let resp = client()
        .get(format!("{}/admin/principals", srv.base))
        .bearer_auth("writer-credential")
        .send()
        .expect("request");
    assert_eq!(
        resp.status(),
        403,
        "listing principals must require Admin, got {}",
        resp.status()
    );

    let resp = client()
        .put(format!("{}/admin/principals", srv.base))
        .bearer_auth("writer-credential")
        .json(&serde_json::json!({
            "name": "escalated",
            "credential": "escalated-credential",
            "grants": [{"collection": "*", "permission": "admin"}]
        }))
        .send()
        .expect("request");
    assert_eq!(
        resp.status(),
        403,
        "a Write principal must not be able to mint an admin"
    );

    // And the attempt created nothing.
    let resp = client()
        .put(format!("{}/collections/users/data", srv.base))
        .bearer_auth("escalated-credential")
        .json(&serde_json::json!({"id": "1"}))
        .send()
        .expect("request");
    assert_eq!(resp.status(), 401, "the refused principal must not exist");
}

/// The last admin cannot be revoked.
#[test]
fn the_last_admin_cannot_be_revoked() {
    let Some(srv) = spawn(Some(BOOTSTRAP), &[]) else {
        panic!("server must start");
    };

    // Find the bootstrap admin's name.
    let listing: serde_json::Value = client()
        .get(format!("{}/admin/principals", srv.base))
        .bearer_auth(BOOTSTRAP)
        .send()
        .expect("request")
        .json()
        .expect("json");
    let name = listing["principals"][0]["name"]
        .as_str()
        .expect("the bootstrap admin must be listed")
        .to_string();

    let resp = client()
        .delete(format!("{}/admin/principals/{name}", srv.base))
        .bearer_auth(BOOTSTRAP)
        .send()
        .expect("request");
    assert_eq!(
        resp.status(),
        409,
        "revoking the only admin would leave the cluster unadministrable"
    );

    // The admin still works.
    let resp = client()
        .get(format!("{}/admin/principals", srv.base))
        .bearer_auth(BOOTSTRAP)
        .send()
        .expect("request");
    assert!(resp.status().is_success());
}

/// A listing must not disclose credentials or their digests.
#[test]
fn listing_principals_discloses_no_credential_material() {
    let Some(srv) = spawn(Some(BOOTSTRAP), &[]) else {
        panic!("server must start");
    };

    let body = client()
        .get(format!("{}/admin/principals", srv.base))
        .bearer_auth(BOOTSTRAP)
        .send()
        .expect("request")
        .text()
        .expect("body");

    assert!(
        !body.contains(BOOTSTRAP),
        "the listing leaked a credential: {body}"
    );
    assert!(
        !body.contains("credential_hash") && !body.contains("credential"),
        "the listing exposed credential material: {body}"
    );
}

/// `GET /collections` shows only what the caller may read, and an entitled-to-nothing
/// caller gets an empty list rather than 403.
#[test]
fn the_collection_listing_is_filtered_to_the_callers_grants() {
    use prkdb::authz::{Grant, Permission, Principal};

    let reader = Principal::new(
        "scoped",
        "scoped-credential",
        vec![Grant::new("users", Permission::Read)],
    );
    let Some(srv) = spawn_seeded(Some(BOOTSTRAP), &[], std::slice::from_ref(&reader)) else {
        panic!("server must start");
    };

    // Create data in two collections as admin.
    for collection in ["users", "orders"] {
        let resp = client()
            .put(format!("{}/collections/{collection}/data", srv.base))
            .bearer_auth(BOOTSTRAP)
            .json(&serde_json::json!({"id": "1", "name": "x"}))
            .send()
            .expect("request");
        assert!(resp.status().is_success(), "seeding {collection}");
    }

    let admin_view: serde_json::Value = client()
        .get(format!("{}/collections", srv.base))
        .bearer_auth(BOOTSTRAP)
        .send()
        .expect("request")
        .json()
        .expect("json");
    let admin_list = admin_view["data"]["collections"].as_array().expect("array");
    assert!(
        admin_list.len() >= 2,
        "the admin should see both collections, saw {admin_list:?}"
    );

    let scoped_view: serde_json::Value = client()
        .get(format!("{}/collections", srv.base))
        .bearer_auth("scoped-credential")
        .send()
        .expect("request")
        .json()
        .expect("json");
    let scoped_list = scoped_view["data"]["collections"]
        .as_array()
        .expect("array");
    assert!(
        scoped_list.iter().all(|c| c.as_str() == Some("users")),
        "a principal granted only users must not see other collections, saw {scoped_list:?}"
    );
    // The total must agree, or it reveals the count of hidden collections.
    assert_eq!(
        scoped_view["data"]["total"].as_u64(),
        Some(scoped_list.len() as u64),
        "the total must count only what was returned"
    );
}

/// `/metrics` requires Admin, not merely a credential.
///
/// Metrics carry collection names, item counts and partition layout — the shape of the
/// database, for anyone who can read them. A per-collection grant is not authority over
/// all of it.
#[test]
fn metrics_require_admin() {
    use prkdb::authz::{Grant, Permission, Principal};

    let reader = Principal::new(
        "metrics-reader",
        "metrics-reader-credential",
        vec![Grant::new("users", Permission::Read)],
    );
    let Some(srv) = spawn_seeded(
        Some(BOOTSTRAP),
        &["--prometheus"],
        std::slice::from_ref(&reader),
    ) else {
        panic!("server must start");
    };

    let resp = client()
        .get(format!("{}/metrics", srv.base))
        .send()
        .expect("request");
    assert_eq!(resp.status(), 401, "metrics must not be public");

    let resp = client()
        .get(format!("{}/metrics", srv.base))
        .bearer_auth("metrics-reader-credential")
        .send()
        .expect("request");
    assert_eq!(
        resp.status(),
        403,
        "a per-collection Read grant is not authority over cluster-wide metrics"
    );

    let resp = client()
        .get(format!("{}/metrics", srv.base))
        .bearer_auth(BOOTSTRAP)
        .send()
        .expect("request");
    assert!(
        resp.status().is_success(),
        "an admin must be able to scrape metrics; got {}",
        resp.status()
    );
}

#[test]
#[should_panic(expected = "unexpected CLI startup failure")]
fn unrelated_cli_exit_is_not_a_missing_principals_refusal() {
    drop(spawn(None, &["--invalid-authz-fixture-option"]));
}
