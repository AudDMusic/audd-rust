//! What arrives at the server when a file is sent.

mod upload_server;

use std::fs::{File, OpenOptions};
use std::io::Write;
use std::path::Path;

use audd::{AudD, AudDError, EnterpriseOptions, Source};
use upload_server::Uploads;

fn client(address: String) -> AudD {
    AudD::builder("test")
        .enterprise_base(address)
        .max_attempts(3)
        .backoff_factor(0.0)
        .build()
        .unwrap()
}

async fn send(source: impl Into<Source>, statuses: Vec<u16>) -> Uploads {
    let (address, uploads) = upload_server::start(statuses, || {});
    client(address)
        .recognize_enterprise(source, EnterpriseOptions::default())
        .await
        .unwrap();
    uploads
}

fn write(path: &Path, content: &[u8]) {
    File::create(path).unwrap().write_all(content).unwrap();
}

#[tokio::test]
async fn every_source_arrives_whole_with_its_length() {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("clip.mp3");
    let content: Vec<u8> = (0..50_000u32).map(|n| b'a' + (n % 26) as u8).collect();
    write(&path, &content);
    let sources = [
        ("clip.mp3", Source::from(path.as_path())),
        ("upload.bin", Source::from(content.clone())),
        (
            "upload.bin",
            Source::Reader(Box::new(std::io::Cursor::new(content.clone()))),
        ),
    ];
    for (name, source) in sources {
        // The second and the third time after a 5xx.
        let uploads = send(source, vec![503, 502]).await;
        let uploads = uploads.lock().unwrap();
        assert_eq!(uploads.len(), 3);
        for upload in uploads.iter() {
            assert_eq!(upload.file(), content);
            assert_eq!(upload.content_length(), Some(upload.received));
            assert!(!upload.head.contains("transfer-encoding"));
            let body = String::from_utf8_lossy(&upload.start);
            assert!(body.contains(&format!("filename=\"{name}\"")), "{name}");
            assert!(body.contains("Content-Type: application/octet-stream"));
        }
    }
}

#[tokio::test]
async fn an_empty_file_is_sent_empty() {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("empty.mp3");
    write(&path, b"");
    let uploads = send(path.as_path(), vec![]).await;
    assert_eq!(uploads.lock().unwrap()[0].file(), b"");
}

/// Some file systems don't know a file's size before it has been read, and say
/// that it's 0.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_file_that_says_it_is_empty_is_read_to_its_end() {
    let path = Path::new("/proc/version");
    let uploads = send(path, vec![]).await;
    let content = std::fs::read(path).unwrap();
    assert_eq!(uploads.lock().unwrap()[0].file(), content);
}

#[cfg(unix)]
#[tokio::test]
async fn a_named_pipe_is_read_to_its_end() {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("pipe");
    let made = std::process::Command::new("mkfifo").arg(&path).status();
    assert!(made.unwrap().success());
    let writer = {
        let path = path.clone();
        std::thread::spawn(move || write(&path, b"from a pipe"))
    };
    let uploads = send(path.as_path(), vec![]).await;
    writer.join().unwrap();
    assert_eq!(uploads.lock().unwrap()[0].file(), b"from a pipe");
}

#[tokio::test]
async fn a_file_that_grows_is_sent_as_it_was_at_the_start() {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("show.wav");
    File::create(&path).unwrap().set_len(50_000_000).unwrap();
    let grown = path.clone();
    let (address, uploads) = upload_server::start(vec![], move || {
        let mut file = OpenOptions::new().append(true).open(&grown).unwrap();
        file.write_all(&[7; 1_000_000]).unwrap();
    });
    client(address)
        .recognize_enterprise(path.as_path(), EnterpriseOptions::default())
        .await
        .unwrap();
    let uploads = uploads.lock().unwrap();
    assert_eq!(uploads.len(), 1);
    assert_eq!(uploads[0].content_length(), Some(uploads[0].received));
    assert!(uploads[0].received < 50_100_000);
}

#[tokio::test]
async fn a_file_that_gets_shorter_is_an_error_and_is_not_sent_again() {
    let folder = tempfile::tempdir().unwrap();
    let path = folder.path().join("show.wav");
    File::create(&path).unwrap().set_len(50_000_000).unwrap();
    let cut = path.clone();
    let (address, uploads) = upload_server::start(vec![], move || {
        let file = OpenOptions::new().write(true).open(&cut).unwrap();
        file.set_len(1000).unwrap();
    });
    let result = client(address)
        .recognize_enterprise(path.as_path(), EnterpriseOptions::default())
        .await;
    assert!(
        matches!(result, Err(AudDError::Connection { .. })),
        "{result:?}"
    );
    std::thread::sleep(std::time::Duration::from_millis(200));
    assert!(uploads.lock().unwrap().len() <= 1);
}

#[tokio::test]
async fn a_folder_is_an_error_before_anything_is_sent() {
    let folder = tempfile::tempdir().unwrap();
    let (address, uploads) = upload_server::start(vec![], || {});
    let result = client(address)
        .recognize_enterprise(folder.path(), EnterpriseOptions::default())
        .await;
    assert!(matches!(result, Err(AudDError::Source(_))), "{result:?}");
    assert!(uploads.lock().unwrap().is_empty());
}
