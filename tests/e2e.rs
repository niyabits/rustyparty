use rustyparty::transfer::{recv_with, send};
use tempfile;
use tokio;

#[tokio::test]
async fn send_then_recv_roundtrip() {
    // Create a source file
    let dir = tempfile::tempdir().unwrap();
    let src = dir.path().join("payload.bin");
    let payload: Vec<u8> = (0..100_000u32).map(|i| i as u8).collect();
    tokio::fs::write(&src, &payload).await.unwrap();

    let recv_dir = dir.path().join("recv");

    // NOTE: we find an open port using port zero. There's a race condition risk
    // where the port is acquired by some other program right after we call
    // drop() to free the port and ensure a free port for the test.
    let l = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = match l.local_addr().unwrap() {
        std::net::SocketAddr::V4(a) => a,
        _ => unreachable!(),
    };
    drop(l);

    // channel for closing the receive loop.
    let (tx, rx) = tokio::sync::oneshot::channel();
    let server = tokio::spawn(recv_with(addr, recv_dir.clone(), 4, async move {
        let _ = rx.await;
    }));

    send(src, addr).await.unwrap();

    tx.send(()).unwrap();
    server.await.unwrap().unwrap();

    assert_eq!(
        tokio::fs::read(recv_dir.join("payload.bin")).await.unwrap(),
        payload
    );
    let mut entries = std::fs::read_dir(&recv_dir).unwrap();
    assert!(
        entries.all(|e| !e.unwrap().file_name().to_str().unwrap().ends_with(".part")),
        "a .part file leaked"
    );
}
