use anyhow::Context;
use std::net::SocketAddrV4;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;
use tokio::fs::{File, OpenOptions};
use tokio::io::{self, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio::time::timeout;

// TODO: make the timeout configurable
const IDLE_TIMEOUT_MILLIS: u64 = 10_000;
const CHUNK_SIZE: usize = 64 * 1024;
// TODO: make configurable
const MAX_CONCURRENT_RECVS: usize = 4;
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

    let mut file = File::open(path).await?;
    copy_exact(&mut file, &mut stream, filesize)
        .await
        .context("sending file")?;

    Ok(())
}

pub async fn recv(addr: SocketAddrV4) -> anyhow::Result<()> {
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("Could not bind to {}", addr.to_string()))?;

    println!("🎉 Listening on {}", listener.local_addr()?);

    // Limit the numbers of concurrent recieves
    let limit = Arc::new(Semaphore::new(MAX_CONCURRENT_RECVS));

    let mut transfers = JoinSet::new();
    let mut permit: Option<OwnedSemaphorePermit> = None;

    loop {
        tokio::select! {
            semaphore = limit.clone().acquire_owned(), if permit.is_none() => {
                permit = Some(semaphore?);
            }
            accepted = listener.accept(), if permit.is_some() => {
                let permit = permit.take();

                let (stream, peer) = accepted?;
                println!("Connection from {peer}");

                transfers.spawn(async move {
                    // The permit is released when the transfer ends
                    let _permit = permit;
                    receive_file(stream)
                        .await
                        .with_context(|| format!("transfer from {peer} failed"))
                });
            }
            sigint = tokio::signal::ctrl_c() => {
                sigint?;
                break;
            }
            Some(done) = transfers.join_next() => match done {
                Ok(Ok(())) => {}
                Ok(Err(e)) => eprintln!("{e:#}"),
                Err(e) => eprintln!("transfer task crashed: {e}"),
            },
        }
    }

    // Stop accepting new connections.
    drop(listener);

    let drain = async {
        while let Some(transfer) = transfers.join_next().await {
            match transfer {
                Ok(res) => match res {
                    Ok(_) => (),
                    Err(e) => eprintln!("Transfer failed: {e:#}"),
                },
                Err(e) => eprintln!("[Unexpected Error] Task did not finish: {e}"),
            }
        }
    };

    // Shutdown transfers if they're taking more than 30 seconds after CTRL+C.
    if timeout(Duration::from_secs(30), drain).await.is_err() {
        eprintln!(
            "{:#} transfers timedout and didn't complete",
            transfers.len()
        );
        transfers.shutdown().await;
    }

    Ok(())
}

/// Receives one file over an accepted connection.
async fn receive_file(mut stream: TcpStream) -> anyhow::Result<()> {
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

    // Read the file size
    let filesize = idle(stream.read_u64(), "reading filesize").await?;

    // Create the `recv` folder if it does not exist
    tokio::fs::create_dir_all("recv").await?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(file_path)
        .await
        .context("Could not create file")?;

    copy_exact(&mut stream, &mut file, filesize)
        .await
        .context("receiving file")?;

    println!(
        "File transfer successful! 🎉 \n {} bytes transferred.",
        filesize
    );

    Ok(())
}

/// Copies exactly `size` bytes from `src` to `dst` in chunks
async fn copy_exact<R, W>(src: &mut R, dst: &mut W, size: u64) -> anyhow::Result<()>
where
    R: AsyncRead + Unpin,
    W: AsyncWrite + Unpin,
{
    let mut chunk = vec![0u8; CHUNK_SIZE];
    let mut remaining = size;
    while remaining > 0 {
        let want = remaining.min(CHUNK_SIZE as u64) as usize;
        let n = idle(src.read(&mut chunk[..want]), "reading chunk").await?;
        anyhow::ensure!(
            n > 0,
            "connection closed after {} of {} bytes",
            size - remaining,
            size
        );
        idle(dst.write_all(&chunk[..n]), "writing chunk").await?;
        remaining -= n as u64;
    }
    Ok(())
}

/// `idle` wraps a future in a timeout and handles the timeout's and future's error
async fn idle<T>(
    fut: impl Future<Output = io::Result<T>>,
    message: &str,
) -> anyhow::Result<T, anyhow::Error> {
    timeout(Duration::from_millis(IDLE_TIMEOUT_MILLIS), fut)
        .await
        .context(format!("[timedout] {message}"))?
        .context(format!("{message}"))
}
