use anyhow::Context;
use std::net::SocketAddrV4;
use std::path::{Path, PathBuf};
use std::time::Duration;
use tokio::fs::{File, OpenOptions};
use tokio::io::{self, AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

// TODO: make the timeout configurable
const IDLE_TIMEOUT_MILLIS: u64 = 10_000;

/*
 * Protocol Format:
 * The protocol sends the file name followed by the file.
 *
 *  [u16    filename_length ;   big-endian  ]
 *  [file   filename_bytes  ;   (UTF-8)     ]
 *  [u64    file_size   ;   big-endian  ]
 *  [file   bytes                       ]
 */

pub async fn send(path: PathBuf, addr: SocketAddrV4) -> anyhow::Result<()> {
    let filepath = path.display();

    let meta = tokio::fs::metadata(&path)
        .await
        .with_context(|| format!("cannot access `{}`", filepath))?;

    anyhow::ensure!(meta.is_file(), "`{}` is not a file", filepath);

    let mut stream = idle(
        TcpStream::connect(addr),
        &format!("could not connect to {addr}"),
    )
    .await?;

    println!("Sending {} ({} bytes) to {}...", filepath, meta.len(), addr);

    let file_name = path
        .file_name()
        .with_context(|| format!("file name not specified in the path {}", filepath))?
        .to_str()
        .context("file name is not valid unicode")?
        .as_bytes();

    let file_name_u16 =
        u16::try_from(file_name.len()).context("Filename is too big. (max 65535 bytes)")?;

    // Send the filename
    idle(stream.write_u16(file_name_u16), "writing filename's size").await?;
    idle(stream.write_all(file_name), "writing filename").await?;

    // Send the filesize
    let filesize = meta.len();
    idle(stream.write_u64(filesize), "writing file size").await?;

    // Transfer the file in chunks, chunking the transfer allows us to timeout
    // individual chunks
    let mut file = File::open(path).await?;

    // Send the file's content
    let mut chunk = vec![0u8; 64 * 1024];
    let mut remaining = filesize;
    while remaining > 0 {
        let want = remaining.min(chunk.len() as u64) as usize;
        let n = idle(file.read(&mut chunk[..want]), "reading file").await?;
        anyhow::ensure!(
            n > 0,
            "connection closed after {} of {} bytes were transferred",
            filesize - remaining,
            filesize
        );
        idle(stream.write_all(&chunk[..n]), "sending file").await?;
        remaining -= n as u64;
    }

    Ok(())
}

pub async fn recv(addr: SocketAddrV4) -> anyhow::Result<()> {
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("Could not bind to {}", addr.to_string()))?;

    println!("🎉 Listening on {}", listener.local_addr()?);
    let (mut stream, _addr) = listener.accept().await?;

    // Create a buffer the size of the file's name.
    let file_name_size = idle(stream.read_u16(), "reading filename's size").await? as usize;
    let mut file_name = vec![0u8; file_name_size];

    // Read the filename.
    idle(stream.read_exact(&mut file_name), "reading filename").await?;

    // Validate incoming path is a normal file.
    let recv_name = String::from_utf8(file_name)?;
    let name = Path::new(&recv_name)
        .file_name()
        .context("Invalid file path")?
        .to_str()
        .context("File path was invalid unicode")?;

    // TODO: change to debug logs
    println!("recieved filename:\t{}", name);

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

    // Read the file size
    let filesize = idle(stream.read_u64(), "reading filesize").await?;

    // Create a 64 KiB chunk
    let mut chunk = vec![0u8; 64 * 1024];
    let mut remaining = filesize;
    while remaining > 0 {
        let want = remaining.min(chunk.len() as u64) as usize;
        let n = idle(stream.read(&mut chunk[..want]), "reading file").await?;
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

/// `idle` wraps a future in a timeout and handles the timeout's and future's error
async fn idle<T>(
    fut: impl Future<Output = io::Result<T>>,
    message: &str,
) -> anyhow::Result<T, anyhow::Error> {
    timeout(Duration::from_millis(IDLE_TIMEOUT_MILLIS), fut)
        .await
        .context(format!("timedout: {message}"))?
        .context(format!("failed: {message}"))
}
