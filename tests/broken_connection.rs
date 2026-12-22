//! How often a request is sent when the connection breaks. The connections are
//! real, to a server on this machine, so the errors are the ones reqwest gives.

use std::io::{Read, Write};
use std::net::{Shutdown, TcpListener, TcpStream};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::thread;

use audd::{AudD, AudDError, EnterpriseOptions};

/// What the server does with a connection.
#[derive(Clone, Copy)]
enum Server {
    /// Reads the whole request, then closes the connection without an answer.
    ClosesAfterTheRequest,
    /// Answers the first request and keeps its connection open; then like `ClosesAfterTheRequest`.
    AnswersOnce,
    /// Reads the whole request, then closes the connection in the middle of the answer.
    ClosesInTheAnswer,
    /// Closes the connection as soon as the first bytes arrive: a TLS handshake that fails.
    ClosesInTheHandshake,
}

/// Starts a server. Returns its address and the number of requests it received
/// (for `ClosesInTheHandshake`: the number of connections).
fn start(server: Server) -> (String, Arc<AtomicUsize>) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap().to_string();
    let received = Arc::new(AtomicUsize::new(0));
    let counter = received.clone();
    thread::spawn(move || {
        for mut connection in listener.incoming().flatten() {
            if matches!(server, Server::ClosesInTheHandshake) {
                let _ = connection.read(&mut [0; 1]);
                counter.fetch_add(1, Ordering::SeqCst);
                continue;
            }
            if read_request(&mut connection) {
                counter.fetch_add(1, Ordering::SeqCst);
            }
            if matches!(server, Server::AnswersOnce) && counter.load(Ordering::SeqCst) == 1 {
                let _ = connection.write_all(
                    b"HTTP/1.1 200 OK\r\ncontent-length: 34\r\n\r\n{\"status\":\"success\",\"result\":null}",
                );
                if read_request(&mut connection) {
                    counter.fetch_add(1, Ordering::SeqCst);
                }
            }
            if matches!(server, Server::ClosesInTheAnswer) {
                let _ = connection
                    .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 1000\r\n\r\n{\"status\":");
            }
            let _ = connection.shutdown(Shutdown::Both);
        }
    });
    (address, received)
}

/// Reads one request to its end. `false` if the connection ended before that.
fn read_request(connection: &mut TcpStream) -> bool {
    let mut data = Vec::new();
    let mut buffer = [0; 65536];
    loop {
        if let Some(end) = find(&data, b"\r\n\r\n") {
            let head = String::from_utf8_lossy(&data[..end]).to_lowercase();
            let body = &data[end + 4..];
            let length = head.lines().find_map(|line| {
                line.strip_prefix("content-length:")?
                    .trim()
                    .parse::<usize>()
                    .ok()
            });
            match length {
                Some(length) if body.len() >= length => return true,
                None if body.ends_with(b"0\r\n\r\n") => return true, // chunked
                _ => {}
            }
        }
        match connection.read(&mut buffer) {
            Ok(n) if n > 0 => data.extend_from_slice(&buffer[..n]),
            _ => return false,
        }
    }
}

fn find(data: &[u8], what: &[u8]) -> Option<usize> {
    data.windows(what.len()).position(|w| w == what)
}

fn client(base: &str) -> AudD {
    AudD::builder("test")
        .api_base(base)
        .enterprise_base(base)
        .max_attempts(3)
        .backoff_factor(0.0)
        .build()
        .unwrap()
}

fn assert_connection_error<T>(result: Result<T, AudDError>) {
    match result {
        Err(AudDError::Connection { .. }) => {}
        Err(other) => panic!("expected a connection error, got {other:?}"),
        Ok(_) => panic!("expected a connection error, got an answer"),
    }
}

#[tokio::test]
async fn recognize_sends_the_file_once_when_the_connection_closes_after_the_upload() {
    let (address, received) = start(Server::ClosesAfterTheRequest);
    let audd = client(&format!("http://{address}"));
    assert_connection_error(audd.recognize(vec![7u8; 200_000]).await);
    assert_eq!(received.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn recognize_sends_each_file_once_when_the_connection_was_kept_open() {
    let (address, received) = start(Server::AnswersOnce);
    let audd = client(&format!("http://{address}"));
    audd.recognize(vec![7u8; 200_000]).await.unwrap();
    assert_connection_error(audd.recognize(vec![7u8; 200_000]).await);
    assert_eq!(received.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn recognize_sends_the_file_once_when_the_answer_breaks_off() {
    let (address, received) = start(Server::ClosesInTheAnswer);
    let audd = client(&format!("http://{address}"));
    assert_connection_error(audd.recognize(vec![7u8; 200_000]).await);
    assert_eq!(received.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn recognize_enterprise_sends_the_file_once_when_the_connection_closes_after_the_upload() {
    let (address, received) = start(Server::ClosesAfterTheRequest);
    let audd = client(&format!("http://{address}"));
    let options = EnterpriseOptions {
        limit: Some(1),
        ..Default::default()
    };
    assert_connection_error(audd.recognize_enterprise(vec![7u8; 200_000], options).await);
    assert_eq!(received.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_change_to_the_streams_is_sent_once_when_the_connection_closes_after_the_request() {
    let (address, received) = start(Server::ClosesAfterTheRequest);
    let audd = client(&format!("http://{address}"));
    assert_connection_error(audd.streams().delete(1).await);
    assert_eq!(received.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_read_is_sent_again_when_the_connection_closes_after_the_request() {
    let (address, received) = start(Server::ClosesAfterTheRequest);
    let audd = client(&format!("http://{address}"));
    assert_connection_error(audd.streams().list().await);
    assert_eq!(received.load(Ordering::SeqCst), 3);
}

#[tokio::test]
async fn recognize_tries_again_when_the_tls_handshake_fails() {
    let (address, connections) = start(Server::ClosesInTheHandshake);
    let audd = client(&format!("https://{address}"));
    assert_connection_error(audd.recognize(vec![7u8; 200_000]).await);
    assert_eq!(connections.load(Ordering::SeqCst), 3);
}
