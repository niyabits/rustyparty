mod transfer;
use std::{
    net::{Ipv4Addr, SocketAddrV4},
    path::PathBuf,
};

use clap::{ArgGroup, Parser};

const DEFAULT_RECV_ADDR: SocketAddrV4 = SocketAddrV4::new(Ipv4Addr::new(0, 0, 0, 0), 7000);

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

    /// Recieve a file
    #[arg(long)]
    recv: bool,

    /// Address to connect to (--send) or listen on (--recv).
    /// Required for --send [defaults to 0.0.0.0:7000 for --recv.]
    #[arg(long, value_name = "IP:PORT", required_unless_present = "recv")]
    addr: Option<SocketAddrV4>,
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();

    if let Some(path) = cli.send {
        let addr = cli.addr.expect("--addr is required with send");
        transfer::send(path, addr).await?;
    } else if cli.recv {
        let addr = cli.addr.unwrap_or(DEFAULT_RECV_ADDR);

        // Create a new file
        // TODO: give users the option to specify the folder
        let recv_path = PathBuf::from("recv");

        transfer::recv(addr, recv_path).await?;
    }

    Ok(())
}
