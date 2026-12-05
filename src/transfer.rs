use std::{net::SocketAddrV4, path::PathBuf};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use anyhow::Context;

pub async fn send(path: PathBuf, addr: SocketAddrV4) -> anyhow::Result<()> {
    // Extract file `Meteadata` from the path.
    let meta = tokio::fs::metadata(&path)
        .await
        .with_context(|| format!("cannot access `{}`", path.display()))?;

    anyhow::ensure!(meta.is_file(), "`{}` is not a file", path.display());

    // Open a TCP Stream.
    let mut stream = TcpStream::connect(addr).await?;
    println!(
        "Sending {} ({} bytes) to {}...",
        path.display(),
        meta.len(),
        addr
    );

    // Send name size (u16) and name
    let file_name = path
        .file_name()
        .with_context(|| format!("File name not specified in the path {}", path.display()))?;

    let name_bytes = file_name
        .to_str()
        .context("File name is not valid unicode")?
        .as_bytes();

    let name_len = u16::try_from(name_bytes.len()).context("Name is too big")?;

    stream.write_u16(name_len).await?;
    stream.write_all(name_bytes).await?;

    // Send file size (u64)
    // stream.write_u64(meta.len()).await?;

    // Send the file's content over the network
    // let mut file = File::open(path).await?;
    // tokio::io::copy(&mut file, &mut stream).await?;

    Ok(())
}

///  listener.accept(), read the header with read_exact, then copy exactly size bytes into a new file using tokio::io::copy(&mut (&mut stream).take(size), &mut file). Using take is important: without it, you can't tell where one file ends.
/// Test it by hand with two terminals on 127.0.0.1, and verify the result with cmp or a checksum.
pub async fn recv(addr: SocketAddrV4) -> anyhow::Result<()> {
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("could not bind to {}", addr.to_string()))?;

    println!("🎉 Listening on {}", listener.local_addr()?);

    let (mut stream, _addr) = listener.accept().await?;

    // Read the file name
    let file_name_size = stream.read_u16().await? as usize;
    let mut buf = vec![0u8; file_name_size];
    stream.read_exact(&mut buf).await?;
    let name = String::from_utf8(buf)?;

    println!("recieved filename: {}", name);
    Ok(())
}
