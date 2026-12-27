//! The CLI must be usable against a server that enforces authorization.
//!
//! # What this guards
//!
//! Every remote subcommand built its client as
//!
//! ```rust,ignore
//! PrkDbClient::new(servers).await?.with_admin_token(token)
//! ```
//!
//! but `new` fetches cluster metadata before returning, and `Metadata` requires `Read`. The
//! credential therefore arrived after the call it was needed for, and the whole remote CLI
//! failed against any secured cluster with
//!
//! ```text
//! Error: Failed to fetch metadata from any bootstrap server or cached node
//! ```
//!
//! which names the network and never mentions authorization.
//!
//! It survived every existing test because they all ran the CLI against an anonymous
//! server. This one starts an authorized server, so reverting `remote_client::connect`
//! back to `new(..).with_admin_token(..)` fails it.
//!
//! The negative case is asserted alongside: a subcommand with no credential must still be
//! refused. Without it, the test would also pass against a server that authorizes nothing.

use std::process::Command;
use std::time::Duration;

#[path = "common/server.rs"]
pub mod server;
use server::ServerProcess;

const BOOTSTRAP: &str = "cli-authorized-bootstrap-credential";

struct Server {
    process: ServerProcess,
    grpc: String,
}

fn schema_command(grpc: &str) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_prkdb-cli"));
    cmd.args(["schema", "--server", grpc, "list"])
        .env_remove("PRKDB_ADMIN_TOKEN")
        .env_remove("PRKDB_CREDENTIAL")
        .env_remove("PRKDB_BOOTSTRAP_TOKEN");
    cmd
}

/// Both ports stay bound from startup. HTTP health alone cannot establish
/// that the credential reaches the initial gRPC metadata request.
fn spawn_authorized() -> Server {
    let directory = tempfile::tempdir().expect("isolated CLI database");
    // ServerProcess::command opts into anonymous access.
    let mut command = Command::new(env!("CARGO_BIN_EXE_prkdb-cli"));
    command
        .arg("--database")
        .arg(directory.path().join("db"))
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
        .env("PRKDB_BOOTSTRAP_TOKEN", BOOTSTRAP)
        .env_remove("PRKDB_ADMIN_TOKEN")
        .env_remove("PRKDB_CREDENTIAL")
        .env_remove("PRKDB_WS_TOKEN")
        .env_remove("PRKDB_CLUSTER_SECRET")
        .env_remove("PRKDB_ADVERTISED_GRPC_ADDR")
        .env_remove("PRKDB_ADVERTISED_HTTP_ADDR")
        .env_remove("PRKDB_PEER_ADVERTISED_GRPC_ADDRS")
        .env_remove("PRKDB_PEER_HTTP_ADDRS")
        .env_remove("RUST_LOG");
    let mut process = ServerProcess::spawn_command(command, directory);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let grpc = runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(15), async {
            let record = process
                .listening()
                .await
                .unwrap_or_else(|error| panic!("{error}"));
            for address in [record.http_address, record.grpc_address] {
                assert!(address.ip().is_loopback());
                assert_ne!(address.port(), 0);
            }
            assert_ne!(record.http_address, record.grpc_address);
            let health = reqwest::get(format!("http://{}/health", record.http_address))
                .await
                .and_then(reqwest::Response::error_for_status)
                .unwrap_or_else(|err| {
                    panic!("health request failed: {err}\n{}", process.diagnostics())
                });
            assert!(health.status().is_success());
            let grpc = format!("http://{}", record.grpc_address);
            let probe = tokio::process::Command::from(schema_command(&grpc))
                .env("PRKDB_CREDENTIAL", BOOTSTRAP)
                .kill_on_drop(true)
                .output()
                .await
                .expect("launch authenticated readiness probe");
            assert!(
                probe.status.success(),
                "authenticated gRPC readiness failed: {probe:?}\n{}",
                process.diagnostics()
            );
            grpc
        })
        .await
        .unwrap_or_else(|_| panic!("server readiness exceeded 15s\n{}", process.diagnostics()))
    });
    Server { process, grpc }
}

fn schema_list(server: &Server, credential_env: Option<(&str, &str)>) -> std::process::Output {
    let mut cmd = schema_command(&server.grpc);
    if let Some((key, value)) = credential_env {
        cmd.env(key, value);
    }
    cmd.output().expect("the CLI binary must run")
}

#[test]
fn dropping_the_authorized_server_removes_its_database() {
    let server = spawn_authorized();
    let path = server.process.database_directory().to_owned();
    assert!(path.join("db").is_dir());
    drop(server);
    assert!(!path.try_exists().unwrap());
}

/// `--admin-token` reaches the metadata fetch, not just the calls after it.
#[test]
fn an_admin_token_authenticates_a_subcommand() {
    let server = spawn_authorized();
    let out = schema_list(&server, Some(("PRKDB_ADMIN_TOKEN", BOOTSTRAP)));

    assert!(
        out.status.success(),
        "schema list with an admin token must succeed against an authorized server.\n\
         stdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// `--credential` works for a principal that is not claiming admin authority.
///
/// Partly tautological, and deliberately so: readiness establishes that the server serves
/// gRPC by making this very call, because no weaker probe (a socket connect, an HTTP
/// health check) distinguishes "listener exists" from "service answers". A regression in
/// this path therefore fails the spawn rather than this assertion — see the panic message
/// in `spawn_authorized`. The assertion stays because the failure it names is the one a
/// reader will look for.
#[test]
fn a_bearer_credential_authenticates_a_subcommand() {
    let server = spawn_authorized();
    let out = schema_list(&server, Some(("PRKDB_CREDENTIAL", BOOTSTRAP)));

    assert!(
        out.status.success(),
        "schema list with a bearer credential must succeed.\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}

/// Without this the two tests above would pass against a server enforcing nothing.
#[test]
fn no_credential_is_still_refused() {
    let server = spawn_authorized();
    let out = schema_list(&server, None);

    assert!(
        !out.status.success(),
        "an unauthenticated schema list must fail against an authorized server; \
         it succeeded, so the server is not enforcing authorization and the positive \
         tests prove nothing.\nstdout: {}",
        String::from_utf8_lossy(&out.stdout)
    );
}
