# audd-rust

[![Powered by AudD](https://img.shields.io/badge/Music_Recognition-AudD_API-2a4eef)](https://audd.io)
[![CI](https://github.com/AudDMusic/audd-rust/actions/workflows/ci.yml/badge.svg)](https://github.com/AudDMusic/audd-rust/actions/workflows/ci.yml)
[![Contract](https://github.com/AudDMusic/audd-rust/actions/workflows/contract.yml/badge.svg)](https://github.com/AudDMusic/audd-rust/actions/workflows/contract.yml)
[![Crates.io](https://img.shields.io/crates/v/audd.svg)](https://crates.io/crates/audd)
[![docs.rs](https://docs.rs/audd/badge.svg)](https://docs.rs/audd)

Official Rust crate for [music recognition API](https://audd.io): identify music from a short audio clip, a long audio file, or a live stream.

The API itself is so simple that it can easily be used even without an SDK: [docs.audd.io](https://docs.audd.io).

## Quickstart

```toml
[dependencies]
audd = "1.6.0"
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
```

Get your API token at [dashboard.audd.io](https://dashboard.audd.io). The first 300 requests are free.

Recognize from a URL:

```rust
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

Recognize from a local file:

```rust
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

`recognize` takes anything `Into<Source>` — `&str` (URL or path, auto-detected), `PathBuf`, `Vec<u8>`, or `Source::Reader(Box<dyn AsyncRead + ...>)` for an arbitrary async reader. It returns `Ok(None)` when the server reports no match.

`cargo run --example recognize_url` exercises the URL hello-world end-to-end against the live API.

## Authentication

Pass the token as a string literal:

```rust
let audd = AudD::new("your-api-token");
```

Or set `AUDD_API_TOKEN` in the environment and let the SDK pick it up:

```rust
let audd = AudD::from_env()?;       // errors if AUDD_API_TOKEN is unset
```

For long-running services that rotate credentials, swap the token in place — the standard and enterprise transports both pick up the new value on their next request:

```rust
audd.set_api_token(fresh)?;
```

## What you get back

`recognize` returns `Option<RecognitionResult>`. `None` means no match; `Some(r)` carries the typed metadata. By default you get the core tags plus AudD's universal song link — no metadata-block opt-in needed:

```rust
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

If you need provider-specific metadata blocks, opt in per call. Request only what you need — each provider you ask for adds latency:

```rust
use audd::RecognizeOptions;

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
```

Valid `return_metadata` values: `apple_music`, `spotify`, `deezer`, `musicbrainz`. The corresponding fields (`r.apple_music`, `r.spotify`, `r.deezer`, `r.musicbrainz`) are `None` when not requested.

For additional form fields the typed options don't cover — every options struct (`RecognizeOptions`, `EnterpriseOptions`) carries an `extra_parameters: Option<&HashMap<String, String>>` field. `StreamPlaysOptions` and `StreamReportOptions` have a method with the same name. Typed fields win on collision.

For long files (hours, days), use `recognize_enterprise` — it returns every match across every chunk:

```rust
use audd::EnterpriseOptions;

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
```

Each `EnterpriseMatch` carries the same core tags plus `score`, `isrc`, `upc`, and a pair of offsets locating where the song plays in your file. Matches from your custom catalog carry `audio_id` instead of the public tags (`is_custom_match()` / `is_public_match()` tell them apart). `start_seconds` and `end_seconds` give that position in seconds, measured from the start of the file — precise because the SDK requests accurate offsets by default. If the response doesn't say where the song ends, `end_seconds` is `None`. Behind them, `start_offset`/`end_offset` are the raw fragment-relative offsets in milliseconds the server returned. Access to `isrc`, `upc`, and `score` requires a Startup plan or higher — [contact us](mailto:api@audd.io) for enterprise features.

## Reading additional metadata

Every typed model carries an `extras: HashMap<String, serde_json::Value>` populated via `#[serde(flatten)]`. It's the supported way to read fields outside the typed surface, including provider blocks the typed shape doesn't expose:

```rust
let Some(r) = audd.recognize("https://audd.tech/example.mp3").await? else { return Ok(()) };
if let Some(tidal) = r.extras.get("tidal") { println!("tidal: {tidal}"); }
```

Because every public model derives `Serialize` and `Deserialize`, you can round-trip recognition results through your own logs, queues, or columnar stores without losing typed fields *or* extras:

```rust
use audd::RecognitionResult;

let bytes = serde_json::to_vec(&r)?;                     // → Kafka, S3, Postgres jsonb, …
let back: RecognitionResult = serde_json::from_slice(&bytes)?;  // typed again, extras intact
```

## Errors

Every fallible method returns `Result<T, AudDError>`. The error type is a single enum with six variants — `Api`, `Server`, `Connection`, `Serialization`, `Source`, `Configuration` — propagate with `?` and dispatch on category via the helper predicates rather than matching on numeric error codes:

```rust
use audd::AudD;

match AudD::new("bad").recognize("https://example.com/clip.mp3").await {
    Ok(_) => {}
    Err(e) if e.is_authentication() => eprintln!("check your token: {e}"),
    Err(e) if e.is_quota()          => eprintln!("monthly quota exhausted"),
    Err(e) if e.is_subscription()   => eprintln!("endpoint not enabled on your plan"),
    Err(e) if e.is_rate_limit()     => eprintln!("backing off — {e}"),
    Err(e) if e.is_invalid_audio()  => eprintln!("bad input audio — {e}"),
    Err(e) => return Err(e),
}
```

The full predicate set: `is_authentication`, `is_quota`, `is_subscription`, `is_custom_catalog_access`, `is_invalid_request`, `is_invalid_audio`, `is_rate_limit`, `is_stream_limit`, `is_not_released`, `is_blocked`, `is_needs_update`, `is_api`. `AudDError::Api` carries `code`, `message`, `kind`, `http_status`, `request_id`, `requested_params`, `request_method`, `branded_message`, and the unparsed `raw_response` for advanced inspection.

## Configuration

`AudD::new` covers the common case. Use `AudD::builder` to tune retries, swap in a configured `reqwest::Client` (corp proxies, mTLS, custom CA bundles, observability sidecars), or override base URLs for testing:

```rust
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
```

Without an injected client, the timeouts are 30 s connect / 60 s read on standard endpoints and 30 s connect / 1 h read on the enterprise endpoint. An injected client keeps its own timeouts on both endpoints, so leave its overall `timeout` unset (or at least an hour) if you call `recognize_enterprise`. Override per call with `RecognizeOptions { timeout: Some(_), .. }` or `EnterpriseOptions { timeout: Some(_), .. }`. A request for [past plays](#past-plays-and-airplay-reports) or for the [custom catalog](#custom-catalog-advanced) can take up to 90 s, one for an airplay report up to 150 s, and an upload to the custom catalog up to 5 minutes, also with an injected client.

A call is tried again when no connection could be made. A recognition is also tried again after an HTTP 5xx answer, and each retry sends the audio again: with `max_attempts(1)`, every call is sent once. After a timeout, or when the connection breaks after the audio was sent, a recognition isn't sent again, because the server may already have it.

## Choosing a TLS backend

The default build is `rustls` with the Mozilla CA bundle — pure-Rust, no system deps, the right choice for almost everyone. Switch to `native-tls` when you need OpenSSL (custom CA trust stores, OpenSSL FIPS, regulated environments) or `vendored-openssl` when the build host lacks `libssl-dev` / `openssl-devel` but you still want the OpenSSL stack at runtime.

| Feature | Default | What it does |
|---|---|---|
| `rustls-tls` | yes | Pure-Rust TLS via [`rustls`](https://github.com/rustls/rustls) + Mozilla roots |
| `native-tls` | no | Platform-native TLS — OpenSSL on Linux, SecureTransport on macOS, SChannel on Windows |
| `vendored-openssl` | no | OpenSSL via `native-tls`, statically linked from a vendored source build |

Pick exactly one. To opt out of `rustls` and use OpenSSL:

```toml
[dependencies]
audd = { version = "1.6.0", default-features = false, features = ["native-tls"] }
```

## Streams

Stream recognition turns AudD into a continuous monitor for an audio stream (internet radio, Twitch, YouTube live, raw HLS/Icecast) and notifies you for every recognized song. Set up streams once, then receive matches via a callback URL, poll for them, or [read the plays later](#past-plays-and-airplay-reports).

```rust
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
```

Inside your callback receiver, parse the POST body into a typed event. The SDK is web-framework-agnostic — pull the body bytes from your framework of choice (`axum`, `actix-web`, `rocket`, `hyper`, …) and pass them to `handle_callback`:

```rust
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

Answer `200 OK` to every POST on the callback path, and log a body you can't read: a callback that gets another status is [put in a queue and sent again](https://docs.audd.io/streams#using-callbacks).

A match is one play of a song. `m.song` is the top match; `m.alternatives` can have other candidates for the same play, sometimes with a different artist or title.

`handle_callback(bytes)` accepts anything `AsRef<[u8]>`. If you already have parsed JSON (queue consumer, replay tool), use `parse_callback(value)` instead.

See [`examples/streams_callback_handler`](./examples/streams_callback_handler.rs) and [`examples/streams_setup`](./examples/streams_setup.rs) for runnable code.

### Receiving events without a callback URL (longpoll)

If hosting a callback receiver isn't an option, longpoll for events from the client side. The poll handle exposes three typed `Stream`s — matches, notifications, errors — drive them with a `tokio::select!` loop. Keep the `errors` arm: if the subscription ends, it says why (for example a `timeout` outside 1 to 120 seconds, or a network failure that outlasted the retries).

```rust
use audd::LongpollOptions;
use futures_util::StreamExt;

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
```

For browser widgets, embedded UIs, or anywhere you need to consume a category without leaking the API token, use the tokenless variant — same `LongpollPoll` handle, same select loop:

```rust
use audd::{LongpollConsumer, LongpollIterateOptions};
use futures_util::StreamExt;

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
```

`audd::derive_longpoll_category(token, radio_id)` is also available as a free function for computing categories on a server and shipping them to a frontend that runs `LongpollConsumer`.

### Past plays and airplay reports

AudD stores the plays of your streams for 13 months, so you can also read them later, without a server of your own. `plays` goes through all the plays in a time range:

```rust
use audd::StreamPlaysOptions;
use chrono::{TimeDelta, TimeZone, Utc}; // cargo add chrono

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
```

A play has everything that a match from a callback has, and also a `play_id` and a `start_time`. To pass it to your code for matches, convert it with `play.into()`. Leave out `radio_ids` to get the plays of all your streams, or pass several IDs. Without times, you get the last 24 hours. `plays_page` returns a single page with a `next_cursor`, for example for a web page with a "Next" button.

`report` counts the plays of each song:

```rust
use audd::StreamReportOptions;

let options = StreamReportOptions::new(start.timestamp(), end.timestamp()).group_by("song");
for row in audd.streams().report(options).await? {
    println!("{} {} — {}", row.plays, row.artist, row.title);
}
```

Without `group_by`, there's a row for each stream, song and day. The days are in UTC, or in the time zone that you set as `timezone`, for example `Europe/Berlin`. If you set one, let the report begin and end at midnight there, too: otherwise, the first and the last day aren't complete.

`report_file` gets the report as a CSV or Excel file:

```rust
use audd::{StreamReportFormat, StreamReportOptions};

let options = StreamReportOptions::new(start.timestamp(), end.timestamp());
let file = audd.streams().report_file(options, StreamReportFormat::Xlsx).await?;
std::fs::write(&file.filename, &file.content)?;
```

A report can cover up to 93 days, and `plays` any number of days. The first stored plays are from December 19, 2026, and plays are stored only while your account has a callback URL (`https://audd.tech/empty/` is enough). What `plays` returns is also a `futures_core::Stream`, so the methods of `futures_util::TryStreamExt` work with it. The [docs](https://docs.audd.io/streams#past-plays-and-airplay-reports) have all the fields.

## Custom catalog (advanced)

> **The custom-catalog endpoint is not how you submit audio for recognition.**
> For recognition, use [`AudD::recognize`] or [`AudD::recognize_enterprise`]. The custom-catalog
> endpoint adds songs to your private fingerprint database for *your* account, and requires
> separate access — contact api@audd.io if you need it. With this access, `recognize` searches
> your songs instead of our music database.

```rust
audd.custom_catalog().add(42, "https://my.song.mp3").await?;

for song in audd.custom_catalog().list().await? {
    println!("{:?} {:?}", song.audio_id, song.duration_ms);
}

audd.custom_catalog().delete(42).await?;
```

The formats and the limits are in the [documentation](https://docs.audd.io/upload_audio_endpoint).

`add` is sent once and never retried automatically: check the error before sending it again (an upload to an `audio_id` that already holds a song replaces it).

## License

MIT — see [LICENSE](./LICENSE).

## Support

- Documentation: <https://docs.audd.io>
- Tokens: <https://dashboard.audd.io>
- Email: api@audd.io
