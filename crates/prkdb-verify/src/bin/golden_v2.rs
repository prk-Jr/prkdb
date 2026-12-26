use std::path::PathBuf;

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let out = PathBuf::from(std::env::args_os().nth(1).expect("out dir"));
    prkdb_verify::golden::write_golden_v2(&out).await
}
