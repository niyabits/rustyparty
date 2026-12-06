use std::{net::SocketAddrV4, path::PathBuf};
use tokio::fs::File;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use anyhow::Context;

/*
 * Protocol Format:
 * The protocol sends the file name followed by the file.
 *
 *  [u16    name_length ;   big-endian  ]
 *  [file   name_bytes  ;   (UTF-8)     ]
 *  [u64    file_size   ;   big-endian  ]
 *  [file   bytes                       ]
 */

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

    // Send the file's name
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

    // Send the file's content
    stream.write_u64(meta.len()).await?;
    let mut file = File::open(path).await?;
    tokio::io::copy(&mut file, &mut stream).await?;

    Ok(())
}

pub async fn recv(addr: SocketAddrV4) -> anyhow::Result<()> {
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("could not bind to {}", addr.to_string()))?;

    println!("🎉 Listening on {}", listener.local_addr()?);

    let (mut stream, _addr) = listener.accept().await?;

    // Read the file's name
    let file_name_size = stream.read_u16().await? as usize;

    let mut file_name_buf = vec![0u8; file_name_size];
    stream.read_exact(&mut file_name_buf).await?;
    let name = String::from_utf8(file_name_buf)?;

    // TODO: change to debug logs
    println!("recieved filename:\t{}", name);

    let file_size = stream.read_u64().await? as usize;

    // TODO: give users the option to specify the folder
    let file_path = "./recv/".to_string() + &name;
    let mut file = File::create(file_path)
        .await
        .context("Could not create file")?;

    tokio::io::copy(&mut (&mut stream).take(file_size as u64), &mut file).await?;

    println!("file size:\t{}", file_size);

    Ok(())
}
