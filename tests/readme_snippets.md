The Rust snippets of [README.md](../README.md), with the lines that a doctest needs around them.
`tests/readme.rs` checks that the README shows the same code.

```rust,no_run
use audd::AudD;

#[tokio::main]
async fn main() -> Result<(), audd::AudDError> {
    let audd = AudD::new("your-api-token");
    if let Some(r) = audd.recognize("https://audd.tech/example.mp3").await? {
        println!("{} — {}",
            r.artist.as_deref().unwrap_or(""),
            r.title.as_deref().unwrap_or(""));
    }
    Ok(())
}
```

```rust,no_run
use audd::{AudD, Source};
use std::path::PathBuf;

#[tokio::main]
async fn main() -> Result<(), audd::AudDError> {
    let audd = AudD::new("your-api-token");
    let result = audd.recognize(Source::Path(PathBuf::from("clip.mp3"))).await?;
    println!("{result:?}");
    Ok(())
}
```

```rust,no_run
# use audd::AudD;
let audd = AudD::new("your-api-token");
# let _ = audd;
```

```rust,no_run
# use audd::AudD;
let audd = AudD::from_env()?;       // errors if AUDD_API_TOKEN is unset
# Ok::<_, audd::AudDError>(())
```

```rust,no_run
# use audd::AudD;
# fn run(audd: AudD, fresh: String) -> Result<(), audd::AudDError> {
audd.set_api_token(fresh)?;
# Ok(()) }
```

```rust,no_run
use audd::{AudD, StreamingProvider};

#[tokio::main]
async fn main() -> Result<(), audd::AudDError> {
    let audd = AudD::new("your-api-token");
    let Some(r) = audd.recognize("https://audd.tech/example.mp3").await? else { return Ok(()) };

    // Core tags
    println!("{} — {}",  r.artist.as_deref().unwrap_or(""), r.title.as_deref().unwrap_or(""));
    println!("album:    {}", r.album.as_deref().unwrap_or(""));
    println!("released: {}", r.release_date.as_deref().unwrap_or(""));
    println!("label:    {}", r.label.as_deref().unwrap_or(""));
    println!("song_link {}", r.song_link.as_deref().unwrap_or(""));

    // Helpers — driven off song_link, work without any return opt-in
    if let Some(thumb) = r.thumbnail_url() { println!("cover art: {thumb}"); }
    if let Some(prev)  = r.preview_url()   { println!("preview:   {prev}"); }
    if let Some(url)   = r.streaming_url(StreamingProvider::Spotify) {
        println!("open in Spotify: {url}");
    }
    Ok(())
}
```

```rust,no_run
# use audd::AudD;
use audd::RecognizeOptions;

# async fn run(audd: AudD) -> Result<(), audd::AudDError> {
let return_metadata = ["apple_music".into(), "spotify".into()];
let Some(r) = audd
    .recognize_with("https://audd.tech/example.mp3", RecognizeOptions {
        return_metadata: Some(&return_metadata),
        ..Default::default()
    })
    .await? else { return Ok(()) };

if let Some(am) = r.apple_music.as_ref() {
    println!("apple_music: {} ({:?})", am.url.as_deref().unwrap_or(""), am.isrc);
}
if let Some(sp) = r.spotify.as_ref() {
    println!("spotify uri: {:?}", sp.uri);
}
# Ok(()) }
```

```rust,no_run
# use audd::AudD;
use audd::EnterpriseOptions;

# async fn run(audd: AudD) -> Result<(), audd::AudDError> {
let matches = audd.recognize_enterprise(
    "podcast.mp3",
    EnterpriseOptions { limit: Some(10), ..Default::default() },
).await?;
for m in matches {
    // start_seconds: where the song starts in your file
    println!("{} s: {} — {}",
        m.start_seconds.unwrap_or(0.0),
        m.artist.as_deref().unwrap_or(""),
        m.title.as_deref().unwrap_or(""));
}
# Ok(()) }
```

```rust,no_run
# use audd::AudD;
# async fn run(audd: AudD) -> Result<(), audd::AudDError> {
let Some(r) = audd.recognize("https://audd.tech/example.mp3").await? else { return Ok(()) };
if let Some(tidal) = r.extras.get("tidal") { println!("tidal: {tidal}"); }
# Ok(()) }
```

```rust,no_run
use audd::RecognitionResult;

# fn run(r: RecognitionResult) -> Result<(), serde_json::Error> {
let bytes = serde_json::to_vec(&r)?;                     // → Kafka, S3, Postgres jsonb, …
let back: RecognitionResult = serde_json::from_slice(&bytes)?;  // typed again, extras intact
# Ok(()) }
```

```rust,no_run
use audd::AudD;

# async fn run() -> Result<(), audd::AudDError> {
match AudD::new("bad").recognize("https://example.com/clip.mp3").await {
    Ok(_) => {}
    Err(e) if e.is_authentication() => eprintln!("check your token: {e}"),
    Err(e) if e.is_quota()          => eprintln!("monthly quota exhausted"),
    Err(e) if e.is_subscription()   => eprintln!("endpoint not enabled on your plan"),
    Err(e) if e.is_rate_limit()     => eprintln!("backing off — {e}"),
    Err(e) if e.is_invalid_audio()  => eprintln!("bad input audio — {e}"),
    Err(e) => return Err(e),
}
# Ok(()) }
```

```rust,no_run
use audd::AudD;
use std::time::Duration;

let client = reqwest::Client::builder()
    .proxy(reqwest::Proxy::all("http://corp-proxy:8080").unwrap())
    .connect_timeout(Duration::from_secs(30))
    .build().unwrap();

let audd = AudD::builder("your-api-token")
    .max_attempts(3)        // attempts per call, the first one included (default 3)
    .backoff_factor(0.5)    // initial backoff seconds, jittered (default 0.5)
    .reqwest_client(client) // shared by standard + enterprise endpoints
    .build()
    .unwrap();
# let _ = audd;
```

```rust,no_run
# use audd::AudD;
# async fn run(audd: AudD) -> Result<(), audd::AudDError> {
let streams = audd.streams();

// 1. Tell AudD where to POST recognition results for your account.
streams.set_callback_url(
    "https://your.app/audd/callback",
    Some(&["apple_music".into(), "spotify".into()]),
    None, // extra_parameters
).await?;

// 2. Add streams to monitor (callbacks: None, extra_parameters: None).
streams.add("https://example.com/radio.m3u8", 1, None, None).await?;
streams.add("twitch:somechannel", 2, None, None).await?;

// 3. Inspect what you have configured.
for s in streams.list().await? {
    println!("{} -> {} (running={})",
        s.radio_id.unwrap_or_default(),
        s.url.as_deref().unwrap_or(""),
        s.stream_running);
}
# Ok(()) }
```

```rust,no_run
use audd::{handle_callback, CallbackEvent};

// Call this with the POST body, then answer 200 OK in every case.
fn on_callback(body: &[u8]) {
    match handle_callback(body) {
        Ok(CallbackEvent::Match(m)) => println!("matched: {} — {}",
            m.song.artist.as_deref().unwrap_or(""),
            m.song.title.as_deref().unwrap_or("")),
        Ok(CallbackEvent::Notification(n)) => println!("notification: {}",
            n.notification_message.as_deref().unwrap_or("")),
        Err(e) => eprintln!("not a callback: {e}"),
    }
}
```

```rust,no_run
# use audd::AudD;
use audd::LongpollOptions;
use futures_util::StreamExt;

# async fn run(audd: AudD) -> Result<(), audd::AudDError> {
let radio_id = 1i64; // any integer you choose — your handle for this stream
let mut poll = audd.streams().longpoll_by_radio_id(radio_id, LongpollOptions::default()).await?;

loop {
    tokio::select! {
        biased;
        Some(err) = poll.errors.next() => { eprintln!("longpoll error: {err}"); break; }
        Some(n)   = poll.notifications.next() => {
            println!("notification: {}", n.notification_message.as_deref().unwrap_or(""));
        }
        Some(m)   = poll.matches.next() => {
            println!("matched: {} — {}",
                m.song.artist.as_deref().unwrap_or(""),
                m.song.title.as_deref().unwrap_or(""));
        }
        else => break,
    }
}
poll.close().await;
# Ok(()) }
```

```rust,no_run
use audd::{LongpollConsumer, LongpollIterateOptions};
use futures_util::StreamExt;

# async fn run() -> Result<(), audd::AudDError> {
let consumer = LongpollConsumer::new("abc123def");
let mut poll = consumer.iterate(LongpollIterateOptions::default());
loop {
    tokio::select! {
        biased;
        Some(err) = poll.errors.next() => return Err(err),
        Some(m)   = poll.matches.next() => {
            println!("matched: {} — {}",
                m.song.artist.as_deref().unwrap_or(""),
                m.song.title.as_deref().unwrap_or(""));
        }
        else => return Ok(()),
    }
}
# }
```

```rust,no_run
# use audd::AudD;
use audd::StreamPlaysOptions;
use chrono::{TimeDelta, TimeZone, Utc}; // cargo add chrono

# async fn run(audd: AudD) -> Result<(), audd::AudDError> {
let start = Utc.with_ymd_and_hms(2026, 12, 20, 0, 0, 0).unwrap();
let end = start + TimeDelta::days(7);

let options = StreamPlaysOptions::default()
    .radio_ids([42])
    .from_time(start.timestamp()) // in seconds since 1970
    .to_time(end.timestamp());
let mut plays = audd.streams().plays(options)?;
while let Some(play) = plays.next().await {
    let play = play?;
    println!("{} {} — {}",
        play.timestamp.as_deref().unwrap_or(""),
        play.song.artist.as_deref().unwrap_or(""),
        play.song.title.as_deref().unwrap_or(""));
}
# Ok(()) }
```

```rust,no_run
# use audd::AudD;
# type Time = chrono::DateTime<chrono::Utc>;
use audd::StreamReportOptions;

# async fn run(audd: AudD, start: Time, end: Time) -> Result<(), audd::AudDError> {
let options = StreamReportOptions::new(start.timestamp(), end.timestamp()).group_by("song");
for row in audd.streams().report(options).await? {
    println!("{} {} — {}", row.plays, row.artist, row.title);
}
# Ok(()) }
```

```rust,no_run
# use audd::AudD;
# type Time = chrono::DateTime<chrono::Utc>;
use audd::{StreamReportFormat, StreamReportOptions};

# async fn run(audd: AudD, start: Time, end: Time) -> Result<(), Box<dyn std::error::Error>> {
let options = StreamReportOptions::new(start.timestamp(), end.timestamp());
let file = audd.streams().report_file(options, StreamReportFormat::Xlsx).await?;
std::fs::write(&file.filename, &file.content)?;
# Ok(()) }
```

```rust,no_run
# use audd::AudD;
# async fn run(audd: AudD) -> Result<(), audd::AudDError> {
audd.custom_catalog().add(42, "https://my.song.mp3").await?;

for song in audd.custom_catalog().list().await? {
    println!("{:?} {:?}", song.audio_id, song.duration_ms);
}

audd.custom_catalog().delete(42).await?;
# Ok(()) }
```
