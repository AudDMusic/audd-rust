//! Listing and deleting the songs of a custom catalog, and what's the same for all of its methods,
//! against a server on this machine.

#![allow(clippy::result_large_err)] // matches lib.rs — `AudDError` is intentionally rich

use std::collections::HashMap;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use audd::{AudD, AudDBuilder, AudDError, AudDEvent, EventKind, RecognizeOptions};
use serde_json::{json, Value};
use wiremock::matchers::any;
use wiremock::{Mock, MockServer, ResponseTemplate};

const METHODS: [&str; 3] = ["upload", "list", "delete"];

fn client(address: &str) -> AudDBuilder {
    let client = AudD::builder("your-api-token").api_base(address);
    client.max_attempts(3).backoff_factor(0.0)
}

async fn serve(answer: ResponseTemplate) -> (MockServer, AudD) {
    // `MockServer::start()` would lend a server that another test uses afterwards, and a request
    // that was given up here could still arrive there.
    let server = MockServer::builder().start().await;
    Mock::given(any()).respond_with(answer).mount(&server).await;
    let audd = client(&server.uri()).build().unwrap();
    (server, audd)
}

fn success(result: Value) -> ResponseTemplate {
    ResponseTemplate::new(200).set_body_json(json!({"status": "success", "result": result}))
}

fn failure(code: i32) -> ResponseTemplate {
    let error = json!({"error_code": code, "error_message": "a reason"});
    ResponseTemplate::new(200).set_body_json(json!({"status": "error", "error": error}))
}

/// The path and the body of each request.
async fn asked(server: &MockServer) -> Vec<(String, String)> {
    let requests = server.received_requests().await.unwrap();
    let shown = |r: &wiremock::Request| {
        let body = String::from_utf8_lossy(&r.body).into_owned();
        (format!("{} {}", r.method, r.url.path()), body)
    };
    requests.iter().map(shown).collect()
}

async fn call(method: &str, audd: &AudD) -> Result<(), AudDError> {
    let catalog = audd.custom_catalog();
    match method {
        "upload" => catalog.add(7, vec![1_u8, 2, 3]).await,
        "list" => catalog.list().await.map(drop),
        _ => catalog.delete(7).await,
    }
}

#[tokio::test]
async fn list_returns_the_songs() {
    let (server, audd) = serve(success(json!([
        {"audio_id": 7, "duration_ms": 238_034, "added": "2026-12-30"},
        {"audio_id": 5_000_000_000_i64, "duration_ms": 215_102},
    ])))
    .await;
    let songs = audd.custom_catalog().list().await.unwrap();
    assert_eq!(songs.len(), 2);
    assert_eq!(songs[0].audio_id, Some(7));
    assert_eq!(songs[0].duration_ms, Some(238_034));
    let added = HashMap::from([("added".to_string(), json!("2026-12-30"))]);
    assert_eq!(songs[0].extras, added);
    assert_eq!(songs[1].audio_id, Some(5_000_000_000));
    assert!(songs[1].extras.is_empty());

    let asked = asked(&server).await;
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0].0, "POST /list/");
    assert!(asked[0].1.contains("your-api-token"));
    assert!(!asked[0].1.contains("audio_id"));
}

#[tokio::test]
async fn list_is_empty_without_a_list() {
    for result in [
        json!([]),
        json!(null),
        json!("nothing"),
        json!(7),
        json!({}),
    ] {
        let (_server, audd) = serve(success(result.clone())).await;
        let songs = audd.custom_catalog().list().await.unwrap();
        assert!(songs.is_empty(), "{result}");
    }
}

#[tokio::test]
async fn list_never_fails_over_an_odd_entry() {
    let odd = json!([
        {"audio_id": "7", "duration_ms": "238034"}, "?", null, [], {"audio_id": 8, "duration_ms": {}},
    ]);
    let (_server, audd) = serve(success(odd)).await;
    let songs = audd.custom_catalog().list().await.unwrap();
    let songs: Vec<_> = songs.iter().map(|s| (s.audio_id, s.duration_ms)).collect();
    assert_eq!(songs, [(Some(7), Some(238_034)), (Some(8), None)]);
}

#[tokio::test]
async fn delete_sends_the_id() {
    let (server, audd) = serve(success(json!(null))).await;
    audd.custom_catalog().delete(5_000_000_000).await.unwrap();
    let asked = asked(&server).await;
    assert_eq!(asked.len(), 1);
    assert_eq!(asked[0].0, "POST /delete/");
    let field = "name=\"audio_id\"\r\n\r\n5000000000\r\n";
    assert!(asked[0].1.contains(field), "{}", asked[0].1);
}

/// Knows no address, and counts how often it's asked: once for each attempt to connect.
struct NoSuchHost(Arc<AtomicUsize>);

impl reqwest::dns::Resolve for NoSuchHost {
    fn resolve(&self, _: reqwest::dns::Name) -> reqwest::dns::Resolving {
        self.0.fetch_add(1, Ordering::SeqCst);
        Box::pin(async { Err("no such host".into()) })
    }
}

/// A list is sent again like every read, a deletion only if nothing was sent, and an upload never.
#[tokio::test]
async fn what_is_sent_again() {
    for (method, after_a_502, without_a_connection) in
        [("upload", 1, 1), ("list", 3, 3), ("delete", 1, 3)]
    {
        let (server, audd) = serve(ResponseTemplate::new(502)).await;
        let error = call(method, &audd).await.unwrap_err();
        assert!(matches!(error, AudDError::Server { .. }), "{error}");
        assert_eq!(asked(&server).await.len(), after_a_502, "{method}");

        let attempts = Arc::new(AtomicUsize::new(0));
        let http = reqwest::Client::builder().no_proxy();
        let http = http.dns_resolver(Arc::new(NoSuchHost(Arc::clone(&attempts))));
        let audd = client("http://nobody.invalid").reqwest_client(http.build().unwrap());
        let error = call(method, &audd.build().unwrap()).await.unwrap_err();
        assert!(matches!(error, AudDError::Connection { .. }), "{error}");
        assert_eq!(
            attempts.load(Ordering::SeqCst),
            without_a_connection,
            "{method}"
        );
    }
}

#[tokio::test]
async fn every_method_says_that_the_account_has_no_access() {
    for method in METHODS {
        for code in [904, 905] {
            let (_server, audd) = serve(failure(code)).await;
            let error = call(method, &audd).await.unwrap_err();
            assert!(error.is_custom_catalog_access(), "{method}: {error:?}");
            assert_eq!(error.error_code(), Some(code));
            let text = error.to_string();
            assert!(text.contains("Using a custom catalog requires"), "{text}");
            assert!(text.contains("api@audd.io"), "{text}");
        }
    }
}

#[tokio::test]
async fn an_upload_explains_that_the_file_is_too_large() {
    let page = "<html>413 Request Entity Too Large</html>";
    let (_server, audd) = serve(ResponseTemplate::new(413).set_body_string(page)).await;
    let error = call("upload", &audd).await.unwrap_err();
    assert!(error.is_invalid_audio(), "{error:?}");
    assert!(
        matches!(
            error,
            AudDError::Api {
                http_status: 413,
                ..
            }
        ),
        "{error:?}"
    );
    let text = error.to_string();
    assert!(
        text.contains("too large to upload. Pass its URL instead"),
        "{text}"
    );
}

#[tokio::test]
async fn too_many_uploads_at_the_same_time() {
    let (_server, audd) = serve(failure(614)).await;
    let error = call("upload", &audd).await.unwrap_err();
    assert!(error.is_rate_limit(), "{error:?}");
}

/// The API can take a minute to answer, and an upload also has to get there.
#[tokio::test]
async fn every_method_waits_longer_than_the_server() {
    for (method, seconds) in [("upload", 300), ("list", 3 * 90), ("delete", 90)] {
        let never = success(json!(null)).set_delay(Duration::from_secs(86_400));
        let (server, audd) = serve(never).await;
        let started = tokio::time::Instant::now();
        let running = tokio::spawn(async move { call(method, &audd).await });
        while server.received_requests().await.unwrap().is_empty() && !running.is_finished() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        // From here on, the clock jumps to the next moment that something waits for.
        tokio::time::pause();
        let error = running.await.unwrap().unwrap_err();
        let waited = started.elapsed().as_secs();
        tokio::time::resume();
        assert!(matches!(error, AudDError::Connection { .. }), "{error}");
        assert!(
            (seconds..seconds + 25).contains(&waited), // a busy machine can add some
            "{method}: {waited} seconds instead of {seconds}"
        );
    }
}

#[tokio::test]
async fn every_method_has_its_events() {
    for method in METHODS {
        let (server, _) = serve(success(json!(null))).await;
        let events = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&events);
        let hook = move |e: &AudDEvent| {
            let event = (e.kind, e.method.clone(), e.url.clone());
            seen.lock().unwrap().push(event);
        };
        let audd = client(&server.uri()).on_event(Arc::new(hook));
        call(method, &audd.build().unwrap()).await.unwrap();
        let event = |kind| {
            let url = format!("{}/{method}/", server.uri());
            (kind, method.to_string(), url)
        };
        let expected = [event(EventKind::Request), event(EventKind::Response)];
        assert_eq!(*events.lock().unwrap(), expected);
    }
}

/// With `all=true`, a custom catalog returns a list: the first match counts.
#[tokio::test]
async fn recognize_takes_the_first_of_several_matches() {
    let all = HashMap::from([("all".to_string(), "true".to_string())]);
    for (result, audio_id) in [
        (
            json!([{"score": 100, "timecode": "01:03", "audio_id": 51885}, {"audio_id": 7}]),
            Some(51885),
        ),
        (json!([]), None),
        (json!(["?"]), None),
        (json!([null]), None),
        (json!([[]]), None),
    ] {
        let (_server, audd) = serve(success(result.clone())).await;
        let options = RecognizeOptions {
            extra_parameters: Some(&all),
            ..Default::default()
        };
        let found = audd.recognize_with("https://x.mp3", options).await.unwrap();
        assert_eq!(found.and_then(|song| song.audio_id), audio_id, "{result}");
    }
}
