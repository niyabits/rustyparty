use rustyparty::{self, transfer};
use std::{
    net::{Ipv4Addr, SocketAddrV4},
    path::PathBuf,
};

use clap::{ArgGroup, Parser};

const DEFAULT_RECV_ADDR: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::new(0, 0, 0, 0), 9000);
const MAX_CONCURRENT_RECVS: usize = 4;

#[derive(Parser, Debug)]
#[command(version, about)]
#[command(group(
    ArgGroup::new("mode")
        .required(true)
        .multiple(false)
        .args(["send", "recv"])
))]
struct Cli {
    /// Send a file
    #[arg(long, value_name = "FILE")]
    send: Option<PathBuf>,

    /// Receive a file
    #[arg(long)]
    recv: bool,

    /// The folder in which the files are received
    #[arg(long, value_name = "RECEIVE FOLDER")]
    recv_folder: Option<PathBuf>,

    /// Address to connect to (--send) or listen on (--recv).
    /// Defaults to 127.0.0.1:9000
    #[arg(long, value_name = "IP:PORT")]
    addr: Option<SocketAddrV4>,

    /// Number of concurrent receives allowed.
    #[arg(long, value_name = "NUMBER OF CONCURRENT RECEIVES", requires = "recv")]
    max_concurrent_recvs: Option<usize>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    if let Some(path) = cli.send {
        let addr = cli.addr.unwrap_or(DEFAULT_RECV_ADDR);
        transfer::send(path, addr).await?;
    } else if cli.recv {
        let addr = cli.addr.unwrap_or(DEFAULT_RECV_ADDR);
        let max_recvs = cli.max_concurrent_recvs.unwrap_or(MAX_CONCURRENT_RECVS);
        if max_recvs == 0 {
            anyhow::bail!("Maximum receives cannot be less than 1.")
        }

        // Create a new file
        let recv_path = cli.recv_folder.unwrap_or(PathBuf::from("recv"));
        transfer::recv(addr, recv_path, max_recvs).await?;
    }

    Ok(())
}
