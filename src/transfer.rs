use anyhow::Context;
use bytesize::ByteSize;
use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use owo_colors::OwoColorize;
use std::net::SocketAddrV4;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;
use tokio::fs::{File, OpenOptions};
use tokio::io::{self, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;
use tokio::time::timeout;

const IDLE_TIMEOUT_MILLIS: u64 = 10_000;
const CHUNK_SIZE: usize = 64 * 1024;

/*
 * Protocol Format:
 * The protocol sends the file name followed by the file.
 *
 *  [u16    filename_length ;   big-endian  ]
 *  [file   filename_bytes  ;   (UTF-8)     ]
 *  [u64    file_size       ;   big-endian  ]
 *  [file   bytes                           ]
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
        .context("file name is not valid unicode")?;

    let file_name_u16 =
        u16::try_from(file_name.len()).context("Filename is too big. (max 65535 bytes)")?;

    // Send the filename
    idle(stream.write_u16(file_name_u16), "writing filename's size").await?;
    idle(stream.write_all(file_name.as_bytes()), "writing filename").await?;

    // Send the filesize
    let filesize = meta.len();
    idle(stream.write_u64(filesize), "writing file size").await?;

    let mut file = File::open(&path).await?;

    // Create a Progress bar
    let pb = file_bar(&file_name, filesize);

    if let Err(e) = copy_exact(&mut file, &mut stream, filesize, pb.clone()).await {
        pb.abandon_with_message("send failed");
        return Err(e).context("send failed");
    }

    pb.finish_with_message("sent");

    Ok(())
}

pub async fn recv(addr: SocketAddrV4, recv_path: PathBuf, max_recvs: usize) -> anyhow::Result<()> {
    recv_with(addr, recv_path, max_recvs, async {
        let _ = tokio::signal::ctrl_c().await;
    })
    .await
}

/// `recv_with` accepts a `shutdown` future which determines when the receive loop
/// stops.
pub async fn recv_with<F>(
    addr: SocketAddrV4,
    recv_path: PathBuf,
    max_recvs: usize,
    shutdown: F,
) -> anyhow::Result<()>
where
    F: Future<Output = ()> + Send,
{
    let listener = TcpListener::bind(addr)
        .await
        .with_context(|| format!("Could not bind to {}", addr.to_string()))?;

    println!("Listening on {}", listener.local_addr()?.green());

    // Limit the numbers of concurrent receives
    let limit = Arc::new(Semaphore::new(max_recvs));

    let mut transfers = JoinSet::new();
    let mut permit: Option<OwnedSemaphorePermit> = None;

    // The receiver supports multiple simultaneous transfers
    let mp = MultiProgress::new();

    tokio::pin!(shutdown);

    loop {
        tokio::select! {
            _ = &mut shutdown => break,
            semaphore = limit.clone().acquire_owned(), if permit.is_none() => {
                permit = Some(semaphore?);
            }
            accepted = listener.accept(), if permit.is_some() => {
                let permit = permit.take();
                let mp = mp.clone();

                let (stream, peer) = accepted?;
                let _ = mp.println(format!("\nConnection from {}", peer.blue()));

                let dir = recv_path.clone();
                transfers.spawn(async move {
                    // The permit is released when the transfer ends
                    let _permit = permit;
                    receive_file(stream, dir, mp)
                        .await
                        .with_context(|| format!("transfer from {peer} failed"))
                });
            }
            Some(done) = transfers.join_next() => match done {
                Ok(Ok(())) => {
                    mp.clear().unwrap();
                }
                Ok(Err(e)) => mp.suspend(|| eprintln!("{e:#}")) ,
                Err(e) => mp.suspend(|| eprintln!("transfer task crashed: {e}")),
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
                    Err(e) => mp.suspend(|| eprintln!("Transfer failed: {e:#}")),
                },
                Err(e) => mp.suspend(|| eprintln!("[Unexpected Error] Task did not finish: {e}")),
            }
        }
    };

    // Shutdown transfers if they're taking more than 30 seconds after CTRL+C.
    if timeout(Duration::from_secs(30), drain).await.is_err() {
        mp.suspend(|| {
            eprintln!(
                "{:#} transfers timedout and didn't complete",
                transfers.len()
            )
        });
        transfers.shutdown().await;
        anyhow::bail!(
            "{} transfers aborted after the drain deadline",
            transfers.len()
        );
    }

    Ok(())
}

/// Global counter for generating temporary file names.
/// A global static is used instead of an Arc<AtomicUsize> since a single
/// process does not run multiple receivers.
static NEXT: AtomicUsize = AtomicUsize::new(0);

/// A `PartialFile` represents a file that has not been transferred yet.
struct PartialFile {
    temp: PathBuf,
    final_path: PathBuf,
    progress_bar: ProgressBar,
    created: bool,
    committed: bool,
}

impl PartialFile {
    /// Create a new `PartialFile`
    fn new(recv_path: &Path, file_name: &str, progress_bar: ProgressBar) -> PartialFile {
        let temp_file_name = PartialFile::temp_file_name(file_name);

        PartialFile {
            temp: recv_path.join(temp_file_name),
            final_path: recv_path.join(file_name),
            progress_bar: progress_bar,
            created: false,
            committed: false,
        }
    }

    /// Creates a temporary file name in the format:
    /// .[file_name].[pid].[int].part
    ///
    /// - Starting '.' makes sure the partial file is hidden.
    /// - The pid to make sure an interrupted receive's partial file does not
    /// create conflict for the next transfer.
    /// - The int makes sure if two files are transferred with the same name
    /// they both can progress independently.
    /// - The name contains `.part` at the end to indicate the file is partial.
    fn temp_file_name(file_name: &str) -> String {
        // NOTE: In rare cases PIDs can collide, a better design will use UUIDs
        let pid = std::process::id();

        format!(
            ".{file_name}.{}.{}.part",
            pid,
            // TODO: Review Ordering. Helpful resource: https://youtu.be/rMGWeSjctlY
            NEXT.fetch_add(1, Ordering::Relaxed)
        )
    }

    /// `commit` renames the temporary file to the expected name.
    ///
    /// NOTE: Ensure the file is not open before calling commit() as DeleteFile
    /// on Windows fail for open files.
    ///
    /// See: https://learn.microsoft.com/en-us/windows/win32/api/winbase/nf-winbase-deletefile
    async fn commit(mut self) -> anyhow::Result<()> {
        // NOTE: As an artefact of calling commit after the transfer is complete
        // If two files with the same name are being transferred then the file
        // to finish the transfer last will be the one written.
        tokio::fs::rename(&self.temp, &self.final_path).await?;
        self.committed = true;
        Ok(())
    }
}

impl Drop for PartialFile {
    fn drop(&mut self) {
        if self.committed {
            return;
        }

        self.progress_bar.abandon_with_message(format!(
            "File transferring failed: {}",
            self.final_path.to_str().unwrap_or("[unknown file path]")
        ));

        if self.created {
            let _ = std::fs::remove_file(&self.temp);
        }
    }
}

/// Receives one file over an accepted connection.
async fn receive_file(
    mut stream: TcpStream,
    recv_path: PathBuf,
    mp: MultiProgress,
) -> anyhow::Result<()> {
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

    let _ = mp.println(format!("Receiving file: {}\n", name.blue()));

    // Read the file size
    let filesize = idle(stream.read_u64(), "reading filesize").await?;

    // Create a new progress bar and add it to MultiProgress
    let pb = mp.add(ProgressBar::new(filesize));
    pb.set_style(bar_style());
    pb.set_message(name.to_string());
    pb.enable_steady_tick(Duration::from_millis(100));

    // Create a `ParialFile` before starting the trasnfer.
    let mut partial_file = PartialFile::new(&recv_path, name, pb.clone());

    // Create the `recv` folder if it does not exist
    tokio::fs::create_dir_all(&recv_path).await?;
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&partial_file.temp)
        .await
        .context("Could not create file")?;

    partial_file.created = true;

    copy_exact(&mut stream, &mut file, filesize, pb.clone())
        .await
        .context("receiving file")?;

    // Close the file to ensure the file can be deleted on Windows.
    drop(file);

    // Commit the file after it is done copying
    partial_file.commit().await?;

    pb.finish_and_clear();

    let bytes_transferred = ByteSize(filesize);
    pb.println(format!(
        "\nSuccessfully received {}\nReceived {} bytes.",
        name.blue(),
        bytes_transferred.display().iec().green(),
    ));

    Ok(())
}

/// Copies exactly `size` bytes from `src` to `dst` in chunks
async fn copy_exact<R, W, P: Progress>(
    src: &mut R,
    dst: &mut W,
    size: u64,
    progress: P,
) -> anyhow::Result<()>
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
        progress.advance(n as u64);
        remaining -= n as u64;
    }
    Ok(())
}

// The trait helps isolate the progress logic from the `copy_exact` logic.
pub trait Progress: Send + Sync {
    fn advance(&self, n: u64);
}

impl Progress for indicatif::ProgressBar {
    fn advance(&self, n: u64) {
        self.inc(n);
    }
}

fn bar_style() -> ProgressStyle {
    ProgressStyle::with_template(
        "{spinner:.blue} {msg:24} [{bar:30}] {bytes}/{total_bytes} \
             {bytes_per_sec} eta {eta}",
    )
    .unwrap()
    .progress_chars("=> ")
}

fn file_bar(name: &str, total: u64) -> ProgressBar {
    let pb = ProgressBar::new(total);
    pb.set_style(bar_style());
    pb.set_message(name.to_string());
    pb
}

// For tests
impl Progress for () {
    fn advance(&self, _n: u64) {}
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

#[cfg(test)]
mod tests {
    use super::*;

    fn hidden_progress_bar() -> ProgressBar {
        let pb = ProgressBar::hidden();
        pb.set_style(bar_style());
        pb
    }

    #[test]
    fn temp_file_name_is_hidden_and_marked_part() {
        let name = PartialFile::temp_file_name("big.bin");

        assert!(name.starts_with('.'), "{name} should be hidden");
        assert!(name.ends_with(".part"), "{name} should be marked partial");
        assert!(name.contains("big.bin"));
    }

    #[test]
    fn temp_file_name_carries_the_pid() {
        let name = PartialFile::temp_file_name("big.bin");

        assert!(name.contains(&std::process::id().to_string()));
    }

    #[test]
    fn temp_file_name_is_unique_per_transfer() {
        // Two files sent simultaneous with the same name should have different
        // temporary names.
        let a = PartialFile::temp_file_name("test.bin");
        let b = PartialFile::temp_file_name("test.bin");

        assert_ne!(a, b);
    }

    #[test]
    fn temp_file_name_never_equals_the_final_name() {
        for name in ["test.bin", ".hidden", "a b.txt"] {
            assert_ne!(PartialFile::temp_file_name(name), name);
        }
    }

    #[test]
    fn partial_file_paths_stay_inside_the_recv_dir() {
        // `receive_file` sanitizes with `Path::file_name()` before building a
        // `PartialFile`; this test pins that layering.
        let dir = Path::new("recv");
        let pf = PartialFile::new(dir, "big.bin", hidden_progress_bar());

        assert_eq!(pf.final_path, dir.join("big.bin"));
        assert!(pf.temp.starts_with(dir));
        assert_eq!(pf.temp.parent(), Some(dir));
        assert!(!pf.created);
        assert!(!pf.committed);
    }

    #[test]
    fn partial_file_temp_sits_next_to_the_final_path() {
        let dir = Path::new("recv");
        let pf = PartialFile::new(dir, "big.bin", hidden_progress_bar());

        assert_eq!(pf.temp.parent(), pf.final_path.parent());

        let temp_name = pf.temp.file_name().unwrap().to_str().unwrap();
        assert!(temp_name.starts_with('.'));
    }

    #[test]
    fn path_traversal_is_reduced_to_a_file_name() {
        assert_eq!(Path::new("../../etc/foo").file_name().unwrap(), "foo");
        assert_eq!(
            Path::new("/tmp/x/test.bin").file_name().unwrap(),
            "test.bin"
        );
        assert_eq!(
            Path::new("nested/../../test.bin").file_name().unwrap(),
            "test.bin"
        );
    }

    #[tokio::test]
    async fn copy_exact_copies_exactly_size_bytes() {
        let src = vec![0xABu8; 5000];

        // Write bytes to `b`
        let (mut a, mut b) = tokio::io::duplex(src.len());
        b.write_all(&src).await.unwrap();

        // Populate a vector from the other end of the stream
        let mut out = Vec::new();
        copy_exact(&mut a, &mut out, src.len() as u64, ())
            .await
            .unwrap();

        assert_eq!(out, src);
    }

    #[tokio::test]
    async fn copy_exact_off_by_one_chunk_size() {
        let transfer_size = CHUNK_SIZE + 1;
        let src = vec![0xCDu8; transfer_size];

        // Keep the duplex buffer intentionally small for streaming.
        let (mut a, mut b) = tokio::io::duplex(4 * 1024);

        let writer = tokio::spawn(async move {
            b.write_all(&src).await.unwrap();
        });

        let mut out = Vec::new();
        copy_exact(&mut a, &mut out, transfer_size as u64, ())
            .await
            .unwrap();
        writer.await.unwrap();

        assert_eq!(out.len(), transfer_size);
        assert!(out.iter().all(|&x| x == 0xCD))
    }

    #[tokio::test]
    async fn copy_exact_reports_early_eof() {
        let (mut a, mut b) = tokio::io::duplex(1024);

        b.write_all(b"test").await.unwrap();
        // drop `b` to stop streaming early
        drop(b);

        let mut out = Vec::new();
        let err = copy_exact(&mut a, &mut out, 100, ()).await.unwrap_err();

        assert_eq!(out, b"test", "partial data should still reach dst");
        assert!(
            format!("{err:#}").contains("connection closed after 4 of 100 bytes"),
            "unexpected error: {err:#}"
        );
    }
}
