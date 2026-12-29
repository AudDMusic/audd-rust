# AGENTS.md

This repository is the official Rust SDK for the AudD music recognition API, published on crates.io as `audd`. It wraps the API (`https://api.audd.io/`, `https://enterprise.audd.io/`): recognition, enterprise recognition of long files, streams and longpoll, custom catalog uploads. It is async (tokio, reqwest).

## Layout

- `src/lib.rs`: crate root and re-exports
- `src/client.rs`: `AudD` (`new`, `from_env`, `builder`), `RecognizeOptions`, `EnterpriseOptions`
- `src/models.rs`: response types and the lenient deserializers (`lenient_opt`, `lenient_vec`, ...)
- `src/errors.rs`: `AudDError` and its `is_*` predicates
- `src/streams.rs`, `plays.rs`, `longpoll.rs`, `custom_catalog.rs`, `advanced.rs`: streams, their past plays and airplay reports, longpoll, custom catalog, the `advanced` namespace
- `src/http.rs`, `retry.rs`, `source.rs`: transport, retries, source detection
- unit tests sit in `#[cfg(test)]` modules inside `src/`
- `tests/integration_wiremock.rs`: client tests against a local wiremock server; `tests/fixtures/`: their fixtures
- `tests/plays.rs`: past plays and airplay reports, against the same kind of server
- `tests/contract.rs`: response parsing checked against fixtures from AudDMusic/audd-openapi
- `examples/`: runnable programs, each declared in `Cargo.toml`
- Features: `rustls-tls` (default), `native-tls`, `vendored-openssl`

## Commands

What CI runs (`.github/workflows/ci.yml`; Rust 1.89.0, stable and beta, with fmt, clippy and doc on stable only):

```sh
cargo fmt --check
cargo clippy --all-targets -- -D warnings
cargo build
cargo test --all-features --no-fail-fast
RUSTDOCFLAGS="-D warnings" cargo doc --no-deps --all-features
```

`rust-version` in `Cargo.toml` is 1.89; code must build on it.

Contract tests (`.github/workflows/contract.yml`) need a checkout of https://github.com/AudDMusic/audd-openapi; without one they skip:

```sh
AUDD_OPENAPI_FIXTURES=../audd-openapi/fixtures cargo test --test contract -- --nocapture
```

## Tests and the live API

- Tests must not call the live API. Use a `wiremock` server, as `tests/integration_wiremock.rs` does.
- Never put a real API token in code, tests, fixtures or docs. Use `your-api-token`.

## Conventions a change must keep

- Deserialization never fails on a missing or wrong-typed field: a convertible value is coerced, anything else becomes `None` (or the default) and the rest of the result survives. Use the `lenient_*` helpers in `src/models.rs` for new fields. Errors come only from `status: error` responses, undecodable JSON, transport failures and invalid caller input. `recognize_tolerates_wrong_typed_fields` in `tests/integration_wiremock.rs` covers this.
- `recognize()` returns `Ok(None)` when the request succeeded and no song matched. That is not an error.
- Type names use `AudD` casing (`AudD`, `AudDError`), never `Audd`.
- Every model keeps an `extras` map (`#[serde(flatten)]`) for server fields outside the typed surface; options structs take `extra_parameters`, and typed fields win on collision.
- Retries follow the classes in `src/retry.rs`: recognition isn't retried on a timeout after the upload, mutating stream calls aren't retried on 5xx, and `custom_catalog().add` is never retried automatically.
- README.md is the full reference. Update it when the public API changes. Its Rust snippets are compiled from `tests/readme_snippets.md`: change them in both files.
- The crate version is `version` in `Cargo.toml`. Pushing a `v*` tag runs `.github/workflows/release.yml`, which publishes to crates.io. Don't tag or publish unless asked.

## Using this SDK in another project

```toml
[dependencies]
audd = "1.5.16"
tokio = { version = "1", features = ["rt-multi-thread", "macros"] }
```

From the README:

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

- `AudD::from_env()?` reads the token from `AUDD_API_TOKEN`. Get a token at https://dashboard.audd.io.
- For long files (full songs, videos, broadcasts, DJ sets) use the enterprise endpoint. It counts one request per 12 seconds of audio, so always set `limit` while developing:

  ```rust
  let matches = audd.recognize_enterprise(
      "/path/to/broadcast.mp3",
      EnterpriseOptions { limit: Some(1), ..Default::default() },
  ).await?;
  ```

- Full docs: https://docs.audd.io/sdks/rust (markdown: https://docs.audd.io/sdks/rust.md). Guide for agents adding AudD to a project: https://docs.audd.io/AGENTS.md
