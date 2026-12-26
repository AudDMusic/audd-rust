//! A server that remembers the uploads it received, without keeping large ones in memory.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};
use std::thread;

/// How much of each body the server keeps.
const KEPT: usize = 100_000;

pub struct Upload {
    /// The request line and the headers, in lower case.
    pub head: String,
    /// The first bytes of the body.
    pub start: Vec<u8>,
    /// How many bytes of the body arrived.
    pub received: u64,
}

impl Upload {
    pub fn content_length(&self) -> Option<u64> {
        self.head.lines().find_map(|line| {
            let value = line.strip_prefix("content-length:")?;
            value.trim().parse().ok()
        })
    }

    /// The content of the part `file`, for an upload that was kept completely.
    #[allow(dead_code)] // not every file of tests needs it
    pub fn file(&self) -> &[u8] {
        let part = find(&self.start, b"name=\"file\"").expect("no part named file");
        let content = part + find(&self.start[part..], b"\r\n\r\n").unwrap() + 4;
        let end = find(&self.start[content..], b"\r\n--").expect("the file has no end");
        &self.start[content..content + end]
    }
}

pub fn find(data: &[u8], what: &[u8]) -> Option<usize> {
    data.windows(what.len()).position(|w| w == what)
}

pub type Uploads = Arc<Mutex<Vec<Upload>>>;

/// Starts the server and returns its address. It answers with `statuses`, one
/// after the other, and then with 200. `when_it_begins` runs when the first
/// bytes of a body have arrived, before the rest is read.
pub fn start(statuses: Vec<u16>, when_it_begins: impl Fn() + Send + 'static) -> (String, Uploads) {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let uploads = Uploads::default();
    let received = uploads.clone();
    thread::spawn(move || {
        for connection in listener.incoming().flatten() {
            receive(connection, &statuses, &received, &when_it_begins);
        }
    });
    (address, uploads)
}

fn receive(
    mut connection: TcpStream,
    statuses: &[u16],
    uploads: &Uploads,
    when_it_begins: &impl Fn(),
) {
    let mut buffer = vec![0; 65536];
    let mut data = Vec::new();
    let body = loop {
        if let Some(end) = find(&data, b"\r\n\r\n") {
            break end + 4;
        }
        match connection.read(&mut buffer) {
            Ok(n) if n > 0 => data.extend_from_slice(&buffer[..n]),
            _ => return,
        }
    };
    let mut upload = Upload {
        head: String::from_utf8_lossy(&data[..body]).to_lowercase(),
        start: data[body..].to_vec(),
        received: (data.len() - body) as u64,
    };
    let length = upload.content_length().unwrap_or(u64::MAX);
    let mut begun = false;
    while upload.received < length {
        if upload.received > 0 && !begun {
            begun = true;
            when_it_begins();
        }
        match connection.read(&mut buffer) {
            Ok(n) if n > 0 => {
                upload.received += n as u64;
                let room = KEPT.saturating_sub(upload.start.len()).min(n);
                upload.start.extend_from_slice(&buffer[..room]);
            }
            _ => break,
        }
    }
    let count = {
        let mut uploads = uploads.lock().unwrap();
        uploads.push(upload);
        uploads.len()
    };
    let status = statuses.get(count - 1).copied().unwrap_or(200);
    let answer = "{\"status\":\"success\",\"result\":[]}";
    let _ = connection.write_all(
        format!(
            "HTTP/1.1 {status} Test\r\ncontent-length: {}\r\nconnection: close\r\n\r\n{answer}",
            answer.len()
        )
        .as_bytes(),
    );
}
