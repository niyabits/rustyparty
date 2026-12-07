use anyhow::Context;
use std::net::SocketAddrV4;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::fs::{File, OpenOptions};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

// TODO: make the timeout configurable
const IDLE_TIMEOUT_MILLIS: u64 = 10_000;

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

    let file_name = path
        .file_name()
        .with_context(|| format!("File name not specified in the path {}", path.display()))?
        .to_str()
        .context("File name is not valid unicode")?
        .as_bytes();

    // Send the file's name
    stream
        .write_u16(
            u16::try_from(file_name.len()).context("Filename is too big. (max 65535 bytes)")?,
        )
        .await?;

    stream.write_all(file_name).await?;

    // Send the file's content
    stream.write_u64(meta.len()).await?;
    let mut file = File::open(path).await?;
    tokio::io::copy(&mut file, &mut stream).await?;

    Ok(())
}

pub async fn recv(addr: SocketAddrV4) -> anyhow::Result<()> {
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("Could not bind to {}", addr.to_string()))?;

    println!("🎉 Listening on {}", listener.local_addr()?);
    let (mut stream, _addr) = listener.accept().await?;

    // Read the file's name
    // Create a buffer the size of the file's name
    let file_name_size = timeout(
        Duration::from_millis(IDLE_TIMEOUT_MILLIS),
        stream.read_u16(),
    )
    .await
    .context(format!(
        "Reading the size of filename exceeded timeout of {} seconds",
        IDLE_TIMEOUT_MILLIS / 1000
    ))?? as usize;

    let mut file_name = vec![0u8; file_name_size];

    // Read the file name from the incoming stream
    timeout(
        Duration::from_millis(IDLE_TIMEOUT_MILLIS),
        stream.read_exact(&mut file_name),
    )
    .await
    .context("Reading the file name failed or exceeded timeout")??;

    // Validate path is a normal file.
    let recv_name = String::from_utf8(file_name)?;
    let name = Path::new(&recv_name)
        .file_name()
        .context("Invalid file path")?
        .to_str()
        .context("File path was invalid unicode")?;

    // TODO: change to debug logs
    println!("recieved filename:\t{}", name);

    // Read the file size
    let filesize = timeout(
        Duration::from_millis(IDLE_TIMEOUT_MILLIS),
        stream.read_u64(),
    )
    .await
    .context("timed out reading file size")??;

    // Create a new file
    // TODO: give users the option to specify the folder
    let file_path = "./recv/".to_string() + &name;

    // Create the `recv` folder if it does not exist
    tokio::fs::create_dir_all("recv").await?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(file_path)
        .await
        .context("Could not create file")?;

    // Transfer the file in chunks, chunking the transfer allows us to timeout
    // individual chunks

    // Create a 64 KiB chunk
    let mut chunk = vec![0u8; 64 * 1024];
    let mut remaining = filesize;
    while remaining > 0 {
        let want = remaining.min(chunk.len() as u64) as usize;
        let n = timeout(
            Duration::from_millis(IDLE_TIMEOUT_MILLIS),
            stream.read(&mut chunk[..want]),
        )
        .await??;
        anyhow::ensure!(
            n > 0,
            "connection closed after {} of {} bytes were transferred",
            filesize - remaining,
            filesize
        );

        // Write the individual chunk to the file
        file.write_all(&chunk[..n]).await?;
        remaining -= n as u64;
    }

    println!(
        "File transfer successful! 🎉 \n {} bytes transferred.",
        filesize
    );

    Ok(())
}
