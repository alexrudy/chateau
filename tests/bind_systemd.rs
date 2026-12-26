//! Socket activation, passing a socket to a child process as systemd does.

#![cfg(feature = "bind-addr")]

use std::io::Read as _;
use std::net::{TcpListener, TcpStream};
use std::os::fd::OwnedFd;
use std::process::{Command, Stdio};

use chateau::server::conn::AcceptExt as _;
use chateau::stream::bind::BindAddr;
use tokio::io::AsyncWriteExt as _;

const CHILD: &str = "CHATEAU_SYSTEMD_CHILD";

/// Runs in the child process, and does nothing otherwise.
#[tokio::test]
async fn activated_child() {
    if std::env::var_os(CHILD).is_none() {
        return;
    }

    let address: BindAddr = "systemd/web".parse().unwrap();
    let listener = address.bind().await.unwrap();
    assert!(address.bind().await.is_err());

    let mut stream = listener.accept().await.unwrap();
    stream.write_all(b"hello").await.unwrap();
}

#[test]
fn listens_on_a_passed_socket() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();

    // The shell moves the socket to descriptor 3, and `exec` keeps the process ID.
    let mut child = Command::new("sh")
        .args([
            "-c",
            r#"exec 3<&0 0</dev/null; LISTEN_PID=$$ exec "$@""#,
            "sh",
        ])
        .arg(std::env::current_exe().unwrap())
        .args(["--exact", "activated_child"])
        .env(CHILD, "1")
        .env("LISTEN_FDS", "1")
        .env("LISTEN_FDNAMES", "web")
        .stdin(Stdio::from(OwnedFd::from(listener)))
        .spawn()
        .unwrap();

    // If the child exits early, nothing holds the socket, and this fails.
    let mut stream = TcpStream::connect(address).unwrap();
    let mut received = String::new();
    stream.read_to_string(&mut received).unwrap();

    assert!(child.wait().unwrap().success());
    assert_eq!(received, "hello");
}
