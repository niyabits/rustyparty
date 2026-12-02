use std::{net::SocketAddrV4, path::PathBuf};

use anyhow::Context;

pub async fn send(path: PathBuf, addr: SocketAddrV4) -> anyhow::Result<()> {
    let meta = tokio::fs::metadata(&path)
        .await
        .with_context(|| format!("cannot access `{}`", path.display()))?;

    anyhow::ensure!(meta.is_file(), "`{}` is not a file", path.display());

    println!(
        "Sending {} ({} bytes) to {addr}...",
        path.display(),
        meta.len()
    );

    // TODO: connect to `addr` and stream the file
    Ok(())
}

pub async fn recv(addr: SocketAddrV4) -> anyhow::Result<()> {
    println!("Listening on {addr}...");

    // TODO: listen and write the incoming file to disk
    Ok(())
}
