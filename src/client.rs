//! Public `AudD` client and its builder.

use std::collections::HashMap;
use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::advanced::Advanced;
use crate::custom_catalog::CustomCatalog;
use crate::errors::{raise_from_error_response, AudDError, ErrorKind};
use crate::http::{HttpClient, HttpResponse, TimeoutProfile};
use crate::models::{lenient_list, EnterpriseChunkResult, EnterpriseMatch, RecognitionResult};
use crate::retry::{retry_async, RetryClass, RetryPolicy};
use crate::source::{prepare_source, Source};
use crate::streams::Streams;

/// Lifecycle stage an [`AudDEvent`] reports on. Ordered by typical occurrence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum EventKind {
    /// Emitted just before the SDK dispatches a request.
    Request,
    /// Emitted on a successful HTTP round-trip (carries `http_status`,
    /// `request_id`, and `elapsed`). Note: an HTTP 4xx/5xx still produces a
    /// `Response` event — the SDK treats body-level `status=error` as the
    /// only "exception" path.
    Response,
    /// Emitted when the request never produced an HTTP response (transport
    /// failure, timeout). `http_status` and `request_id` will be `None`.
    Exception,
}

/// Inspection event emitted by the SDK request lifecycle.
///
/// Plain data; never carries the api_token or request/response body bytes.
/// Hook authors who need extra context can stash provider-specific fields in
/// [`Self::extras`] (the SDK leaves it empty).
///
/// Implements `Serialize` / `Deserialize` so observability hooks can write
/// events straight to a log/queue. `elapsed` round-trips as a `Duration` (a
/// `{secs, nanos}` object).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AudDEvent {
    /// Lifecycle stage.
    pub kind: EventKind,
    /// AudD method name (e.g. `"recognize"`, `"recognize_enterprise"`).
    pub method: String,
    /// Endpoint URL the SDK targeted (no `api_token` query parameter).
    pub url: String,
    /// `x-request-id` header from the response, when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    /// HTTP status the server returned. Set on [`EventKind::Response`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http_status: Option<u16>,
    /// Wall-clock time spent on this request (request kinds report `0`).
    pub elapsed: Duration,
    /// AudD numeric error code, when known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error_code: Option<i32>,
    /// Reserved for SDK consumers; the SDK itself ships an empty map.
    #[serde(default, skip_serializing_if = "HashMap::is_empty")]
    pub extras: HashMap<String, Value>,
}

/// Signature for the [`AudDBuilder::on_event`] inspection hook. Hook panics
/// are caught by the SDK so observability never breaks the request path.
pub type OnEventHook = Arc<dyn Fn(&AudDEvent) + Send + Sync + 'static>;

const API_BASE: &str = "https://api.audd.io";
const ENTERPRISE_BASE: &str = "https://enterprise.audd.io";
const HTTP_CLIENT_ERROR_FLOOR: u16 = 400;
const HTTP_TOO_LARGE: u16 = 413;
const DEPRECATED_PARAMS_CODE: i32 = 51;

/// Environment variable consulted when an api_token is not passed explicitly.
pub(crate) const TOKEN_ENV_VAR: &str = "AUDD_API_TOKEN";

/// Resolve an api_token from `(explicit arg or "")` → `AUDD_API_TOKEN` → error.
///
/// Used by [`AudDBuilder::build`] and [`AudD::from_env`]. Empty strings count
/// as "not supplied".
fn resolve_token(explicit: &str) -> Result<String, AudDError> {
    if !explicit.is_empty() {
        return Ok(explicit.to_string());
    }
    if let Ok(env) = std::env::var(TOKEN_ENV_VAR) {
        if !env.is_empty() {
            return Ok(env);
        }
    }
    Err(AudDError::Configuration {
        message: format!(
            "AudD api_token not supplied and {TOKEN_ENV_VAR} env var is unset. \
Get a token at https://dashboard.audd.io and pass it to AudD::new(...) or \
set {TOKEN_ENV_VAR} and call AudD::from_env()."
        ),
    })
}

/// Async client for the AudD music recognition API.
///
/// Construct with [`AudD::new`] for the common case, or [`AudD::builder`] to
/// override retries, timeouts, base URLs, or supply a configured
/// [`reqwest::Client`].
///
/// `AudD` holds an internal connection pool. Drop it (or call
/// [`AudD::close`]) once you're done. Cloning `AudD` is cheap.
#[derive(Debug, Clone)]
pub struct AudD {
    inner: AudDInner,
}

#[derive(Clone)]
pub(crate) struct AudDInner {
    /// Shared, mutable token. The same `Arc<RwLock<String>>` is held by the
    /// standard + enterprise [`HttpClient`]s, so `AudD::set_api_token` updates
    /// all three points in one swap.
    pub(crate) api_token: Arc<RwLock<String>>,
    pub(crate) http: HttpClient,
    pub(crate) enterprise_http: HttpClient,
    pub(crate) max_attempts: u32,
    pub(crate) backoff_factor: f64,
    pub(crate) api_base: String,
    pub(crate) enterprise_base: String,
    /// Optional inspection hook. See [`AudDBuilder::on_event`].
    pub(crate) on_event: Option<OnEventHook>,
}

impl std::fmt::Debug for AudDInner {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        // `OnEventHook` is `dyn Fn`, which doesn't implement `Debug`. Show
        // whether one is registered without trying to render it.
        f.debug_struct("AudDInner")
            .field("api_token", &"<redacted>")
            .field("http", &self.http)
            .field("enterprise_http", &self.enterprise_http)
            .field("max_attempts", &self.max_attempts)
            .field("backoff_factor", &self.backoff_factor)
            .field("api_base", &self.api_base)
            .field("enterprise_base", &self.enterprise_base)
            .field(
                "on_event",
                &self.on_event.as_ref().map(|_| "Fn(&AudDEvent)"),
            )
            .finish()
    }
}

impl AudDInner {
    /// Snapshot the current api_token under a brief read lock.
    pub(crate) fn api_token(&self) -> String {
        self.api_token
            .read()
            .map(|g| g.clone())
            .unwrap_or_else(|p| p.into_inner().clone())
    }

    /// Invoke the registered [`OnEventHook`] (if any) with the given event,
    /// catching panics so a misbehaved hook never breaks the request path.
    pub(crate) fn emit_event(&self, event: &AudDEvent) {
        let Some(hook) = self.on_event.as_ref() else {
            return;
        };
        // `catch_unwind` requires `UnwindSafe`; the hook is `Fn` over a borrow
        // and may close over arbitrary state, so wrap with `AssertUnwindSafe`.
        let _ = std::panic::catch_unwind(AssertUnwindSafe(|| hook(event)));
    }

    /// Emit the [`EventKind::Request`] event for a call and return its start
    /// instant for the matching completion event.
    pub(crate) fn emit_request(&self, method: &str, url: &str) -> Instant {
        self.emit_event(&AudDEvent {
            kind: EventKind::Request,
            method: method.to_string(),
            url: url.to_string(),
            request_id: None,
            http_status: None,
            elapsed: Duration::from_secs(0),
            error_code: None,
            extras: HashMap::new(),
        });
        Instant::now()
    }

    /// Emit the [`EventKind::Response`] completion event for a call.
    pub(crate) fn emit_response(
        &self,
        method: &str,
        url: &str,
        started: Instant,
        resp: &crate::http::HttpResponse,
    ) {
        self.emit_event(&AudDEvent {
            kind: EventKind::Response,
            method: method.to_string(),
            url: url.to_string(),
            request_id: resp.request_id.clone(),
            http_status: Some(resp.http_status),
            elapsed: started.elapsed(),
            error_code: None,
            extras: HashMap::new(),
        });
    }

    /// Emit the [`EventKind::Exception`] completion event for a call.
    pub(crate) fn emit_exception(
        &self,
        method: &str,
        url: &str,
        started: Instant,
        error: &AudDError,
    ) {
        self.emit_event(&AudDEvent {
            kind: EventKind::Exception,
            method: method.to_string(),
            url: url.to_string(),
            request_id: error.request_id().map(str::to_string),
            http_status: None,
            elapsed: started.elapsed(),
            error_code: error.error_code(),
            extras: HashMap::new(),
        });
    }

    pub(crate) fn read_policy(&self) -> RetryPolicy {
        RetryPolicy::new(RetryClass::Read)
            .with_max_attempts(self.max_attempts)
            .with_backoff_factor(self.backoff_factor)
    }

    pub(crate) fn recognition_policy(&self) -> RetryPolicy {
        RetryPolicy::new(RetryClass::Recognition)
            .with_max_attempts(self.max_attempts)
            .with_backoff_factor(self.backoff_factor)
    }

    pub(crate) fn mutating_policy(&self) -> RetryPolicy {
        RetryPolicy::new(RetryClass::Mutating)
            .with_max_attempts(self.max_attempts)
            .with_backoff_factor(self.backoff_factor)
    }
}

/// Builder for [`AudD`]. Construct via [`AudD::builder`].
#[derive(Clone)]
pub struct AudDBuilder {
    api_token: String,
    max_attempts: u32,
    backoff_factor: f64,
    reqwest_client: Option<reqwest::Client>,
    api_base: String,
    enterprise_base: String,
    on_event: Option<OnEventHook>,
}

impl std::fmt::Debug for AudDBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AudDBuilder")
            .field("api_token", &"<redacted>")
            .field("max_attempts", &self.max_attempts)
            .field("backoff_factor", &self.backoff_factor)
            .field(
                "reqwest_client",
                &self.reqwest_client.as_ref().map(|_| "<custom>"),
            )
            .field("api_base", &self.api_base)
            .field("enterprise_base", &self.enterprise_base)
            .field(
                "on_event",
                &self.on_event.as_ref().map(|_| "Fn(&AudDEvent)"),
            )
            .finish()
    }
}

impl AudDBuilder {
    fn new(api_token: impl Into<String>) -> Self {
        Self {
            api_token: api_token.into(),
            max_attempts: 3,
            backoff_factor: 0.5,
            reqwest_client: None,
            api_base: API_BASE.to_string(),
            enterprise_base: ENTERPRISE_BASE.to_string(),
            on_event: None,
        }
    }

    /// Set the maximum number of attempts per call (including the first attempt).
    /// Default is `3`. `1` disables retries.
    #[must_use]
    pub fn max_attempts(mut self, n: u32) -> Self {
        self.max_attempts = n;
        self
    }

    /// Set the base backoff factor (in seconds) for retries. Default is `0.5`.
    #[must_use]
    pub fn backoff_factor(mut self, f: f64) -> Self {
        self.backoff_factor = f;
        self
    }

    /// Inject a configured [`reqwest::Client`]. Use this for corporate proxies,
    /// mTLS, custom CA bundles, observability sidecars, etc.
    ///
    /// When you supply your own client we don't override its timeouts; configure
    /// timeouts via `reqwest::ClientBuilder` before passing it in. Only longpoll,
    /// past plays and airplay reports have a timeout of their own, as long as the
    /// server needs. The standard and enterprise endpoints will share the client.
    #[must_use]
    pub fn reqwest_client(mut self, client: reqwest::Client) -> Self {
        self.reqwest_client = Some(client);
        self
    }

    /// Override the base URL for standard endpoints — useful for testing
    /// against `wiremock`.
    #[must_use]
    pub fn api_base(mut self, url: impl Into<String>) -> Self {
        self.api_base = url.into();
        self
    }

    /// Override the base URL for the enterprise endpoint.
    #[must_use]
    pub fn enterprise_base(mut self, url: impl Into<String>) -> Self {
        self.enterprise_base = url.into();
        self
    }

    /// Register an inspection hook that receives request / response /
    /// exception lifecycle events for every API call — recognition,
    /// enterprise recognition, stream management, custom-catalog uploads, and
    /// `advanced` requests. The hook is invoked synchronously inside
    /// the request future; **panics raised by the hook are caught and
    /// suppressed** so observability never breaks the request path.
    ///
    /// Events never carry the `api_token` or request / response body bytes —
    /// hook authors who want body access should layer their own
    /// `reqwest::Client` and inject it via [`Self::reqwest_client`].
    ///
    /// ```no_run
    /// # use std::sync::Arc;
    /// # use audd::{AudD, AudDEvent, EventKind};
    /// let audd = AudD::builder("your-api-token")
    ///     .on_event(Arc::new(|e: &AudDEvent| {
    ///         eprintln!("audd[{:?}] {} -> {:?}", e.kind, e.method, e.http_status);
    ///     }))
    ///     .build()
    ///     .unwrap();
    /// # let _ = audd;
    /// ```
    #[must_use]
    pub fn on_event(mut self, hook: OnEventHook) -> Self {
        self.on_event = Some(hook);
        self
    }

    /// Build the [`AudD`] client.
    ///
    /// If the builder was constructed with an empty token, the SDK falls back
    /// to the `AUDD_API_TOKEN` environment variable. If neither is set, returns
    /// [`AudDError::Configuration`] pointing at <https://dashboard.audd.io>.
    ///
    /// # Errors
    ///
    /// * [`AudDError::Configuration`] when no token can be resolved.
    /// * [`AudDError::Connection`] if `reqwest::Client::build()` fails.
    pub fn build(self) -> Result<AudD, AudDError> {
        let token = resolve_token(&self.api_token)?;
        // One `Arc<RwLock<String>>` shared across the standard + enterprise
        // transports — `AudD::set_api_token` rotates them in lock-step.
        let token = Arc::new(RwLock::new(token));
        let (http, enterprise_http) = if let Some(client) = self.reqwest_client {
            (
                HttpClient::from_client(Arc::clone(&token), client.clone()),
                HttpClient::from_client(Arc::clone(&token), client),
            )
        } else {
            (
                HttpClient::new(Arc::clone(&token), TimeoutProfile::Standard)?,
                HttpClient::new(Arc::clone(&token), TimeoutProfile::Enterprise)?,
            )
        };
        Ok(AudD {
            inner: AudDInner {
                api_token: token,
                http,
                enterprise_http,
                max_attempts: self.max_attempts,
                backoff_factor: self.backoff_factor,
                api_base: self.api_base,
                enterprise_base: self.enterprise_base,
                on_event: self.on_event,
            },
        })
    }
}

impl AudD {
    /// Build a client with the standard defaults. Pass `""` to fall back on the
    /// `AUDD_API_TOKEN` environment variable.
    ///
    /// # Panics
    ///
    /// Panics if no token is resolvable (use [`Self::try_new`] /
    /// [`Self::from_env`] for a `Result`-returning sibling) or if
    /// `reqwest::Client::build()` fails — exceedingly rare on a system with a
    /// working TLS stack.
    #[must_use]
    pub fn new(api_token: impl Into<String>) -> Self {
        Self::builder(api_token)
            .build()
            .expect("api_token must be supplied or AUDD_API_TOKEN must be set")
    }

    /// Result-returning sibling of [`Self::new`]: build a client with defaults,
    /// falling back to `AUDD_API_TOKEN` when `api_token` is empty.
    ///
    /// # Errors
    ///
    /// * [`AudDError::Configuration`] when no token can be resolved.
    /// * [`AudDError::Connection`] if `reqwest::Client::build()` fails.
    pub fn try_new(api_token: impl Into<String>) -> Result<Self, AudDError> {
        Self::builder(api_token).build()
    }

    /// Build a client whose token comes from the `AUDD_API_TOKEN` environment
    /// variable. Equivalent to [`Self::try_new`] with an empty argument.
    ///
    /// # Errors
    ///
    /// * [`AudDError::Configuration`] if `AUDD_API_TOKEN` is unset or empty.
    /// * [`AudDError::Connection`] if `reqwest::Client::build()` fails.
    pub fn from_env() -> Result<Self, AudDError> {
        Self::builder("").build()
    }

    /// Begin building an [`AudD`].
    pub fn builder(api_token: impl Into<String>) -> AudDBuilder {
        AudDBuilder::new(api_token)
    }

    /// `streams.*` namespace.
    pub fn streams(&self) -> Streams<'_> {
        Streams::new(&self.inner)
    }

    /// `custom_catalog.*` namespace. Read the warning on
    /// [`CustomCatalog::add`] before using.
    pub fn custom_catalog(&self) -> CustomCatalog<'_> {
        CustomCatalog::new(&self.inner)
    }

    /// `advanced.*` namespace — lyrics search and a generic raw-request escape
    /// hatch.
    pub fn advanced(&self) -> Advanced<'_> {
        Advanced::new(&self.inner)
    }

    /// Recognize a song from a URL, file path, raw bytes, or async reader.
    ///
    /// Returns `Ok(None)` when the server returns `status=success` with
    /// `result=null` — i.e. no match was found.
    ///
    /// `return_` accepts a slice of metadata service names (e.g.
    /// `&["apple_music".into(), "spotify".into()]`).
    ///
    /// # Errors
    ///
    /// Returns [`AudDError`] for transport, server, or parse failures.
    pub async fn recognize(
        &self,
        source: impl Into<Source>,
    ) -> Result<Option<RecognitionResult>, AudDError> {
        self.recognize_with(source, RecognizeOptions::default())
            .await
    }

    /// Like [`Self::recognize`] but with the optional knobs explicit.
    ///
    /// # Errors
    ///
    /// Same as [`Self::recognize`].
    pub async fn recognize_with(
        &self,
        source: impl Into<Source>,
        opts: RecognizeOptions<'_>,
    ) -> Result<Option<RecognitionResult>, AudDError> {
        let reopen = prepare_source(source.into())?;
        let return_str = opts.return_metadata.map(|v| v.join(","));
        let market = opts.market.map(str::to_string);
        let timeout = opts.timeout;
        let extra_parameters: Option<Vec<(String, String)>> = opts
            .extra_parameters
            .map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())).collect());
        let url = format!("{}/", self.inner.api_base);
        let http = self.inner.http.clone();

        let started = Instant::now();
        self.inner.emit_event(&AudDEvent {
            kind: EventKind::Request,
            method: "recognize".into(),
            url: url.clone(),
            request_id: None,
            http_status: None,
            elapsed: Duration::from_secs(0),
            error_code: None,
            extras: HashMap::new(),
        });

        let resp = match retry_async(
            || {
                let reopen = &reopen;
                let return_str = return_str.clone();
                let market = market.clone();
                let extra_parameters = extra_parameters.clone();
                let url = url.clone();
                let http = http.clone();
                async move {
                    let prepared = reopen().await?;
                    let form = prepared.apply(reqwest::multipart::Form::new())?;
                    let mut fields: Vec<(&str, String)> = Vec::new();
                    // extra_parameters first; typed fields override on collision.
                    if let Some(extras) = extra_parameters.as_ref() {
                        for (k, v) in extras {
                            fields.push((k.as_str(), v.clone()));
                        }
                    }
                    if let Some(r) = return_str.as_ref() {
                        fields.push(("return", r.clone()));
                    }
                    if let Some(m) = market.as_ref() {
                        fields.push(("market", m.clone()));
                    }
                    http.post_form(&url, &fields, Some(form), timeout).await
                }
            },
            self.inner.recognition_policy(),
        )
        .await
        {
            Ok(r) => r,
            Err(e) => {
                self.inner.emit_event(&AudDEvent {
                    kind: EventKind::Exception,
                    method: "recognize".into(),
                    url,
                    request_id: e.request_id().map(str::to_string),
                    http_status: None,
                    elapsed: started.elapsed(),
                    error_code: e.error_code(),
                    extras: HashMap::new(),
                });
                return Err(e);
            }
        };

        self.inner.emit_event(&AudDEvent {
            kind: EventKind::Response,
            method: "recognize".into(),
            url,
            request_id: resp.request_id.clone(),
            http_status: Some(resp.http_status),
            elapsed: started.elapsed(),
            error_code: None,
            extras: HashMap::new(),
        });
        decode_recognize(resp)
    }

    /// Recognize a long file via the enterprise endpoint. Returns all matches
    /// across all chunks. Default read/write timeout is 1 hour.
    ///
    /// # Errors
    ///
    /// Returns [`AudDError`] for transport, server, or parse failures.
    pub async fn recognize_enterprise(
        &self,
        source: impl Into<Source>,
        opts: EnterpriseOptions<'_>,
    ) -> Result<Vec<EnterpriseMatch>, AudDError> {
        let reopen = prepare_source(source.into())?;
        let return_str = opts.return_metadata.map(|v| v.join(","));
        let url = format!("{}/", self.inner.enterprise_base);
        let http = self.inner.enterprise_http.clone();
        let extra: Vec<(&'static str, String)> =
            build_enterprise_fields(return_str.as_deref(), &opts);
        let extra_parameters: Option<Vec<(String, String)>> = opts
            .extra_parameters
            .map(|m| m.iter().map(|(k, v)| (k.clone(), v.clone())).collect());

        let started = Instant::now();
        self.inner.emit_event(&AudDEvent {
            kind: EventKind::Request,
            method: "recognize_enterprise".into(),
            url: url.clone(),
            request_id: None,
            http_status: None,
            elapsed: Duration::from_secs(0),
            error_code: None,
            extras: HashMap::new(),
        });

        let resp = match retry_async(
            || {
                let reopen = &reopen;
                let extra = extra.clone();
                let extra_parameters = extra_parameters.clone();
                let url = url.clone();
                let http = http.clone();
                async move {
                    let prepared = reopen().await?;
                    let form = prepared.apply(reqwest::multipart::Form::new())?;
                    let mut fields: Vec<(&str, String)> = Vec::new();
                    // extra_parameters first; typed fields override on collision.
                    if let Some(ex) = extra_parameters.as_ref() {
                        for (k, v) in ex {
                            fields.push((k.as_str(), v.clone()));
                        }
                    }
                    for (k, v) in &extra {
                        fields.push((*k, v.clone()));
                    }
                    http.post_form(&url, &fields, Some(form), opts.timeout)
                        .await
                }
            },
            self.inner.recognition_policy(),
        )
        .await
        {
            Ok(r) => r,
            Err(e) => {
                self.inner.emit_event(&AudDEvent {
                    kind: EventKind::Exception,
                    method: "recognize_enterprise".into(),
                    url,
                    request_id: e.request_id().map(str::to_string),
                    http_status: None,
                    elapsed: started.elapsed(),
                    error_code: e.error_code(),
                    extras: HashMap::new(),
                });
                return Err(e);
            }
        };

        self.inner.emit_event(&AudDEvent {
            kind: EventKind::Response,
            method: "recognize_enterprise".into(),
            url,
            request_id: resp.request_id.clone(),
            http_status: Some(resp.http_status),
            elapsed: started.elapsed(),
            error_code: None,
            extras: HashMap::new(),
        });
        decode_enterprise(resp)
    }

    /// Drop the underlying HTTP transport explicitly. Equivalent to dropping
    /// the `AudD` value (provided here for parity with the sibling SDKs'
    /// context-manager protocol).
    pub async fn close(self) {
        self.inner.http.close();
        self.inner.enterprise_http.close();
    }

    /// Snapshot the in-effect api_token (after any rotations).
    ///
    /// Returns an owned `String` because the token sits behind an
    /// `Arc<RwLock>` to support [`Self::set_api_token`].
    #[must_use]
    pub fn api_token(&self) -> String {
        self.inner.api_token()
    }

    /// Atomically rotate the api_token used for subsequent requests.
    ///
    /// In-flight requests continue with the previous snapshot — there's no
    /// abort. Thread-safe across concurrent `recognize`, `streams.*`, etc.
    /// calls; backed by a shared `Arc<RwLock<String>>` so the standard and
    /// enterprise transports both pick up the new token immediately.
    ///
    /// # Errors
    ///
    /// Returns [`AudDError::Configuration`] when `new_token` is empty.
    pub fn set_api_token(&self, new_token: impl Into<String>) -> Result<(), AudDError> {
        let new_token = new_token.into();
        if new_token.is_empty() {
            return Err(AudDError::Configuration {
                message: "set_api_token requires a non-empty token".to_string(),
            });
        }
        // Both `HttpClient`s hold clones of the same `Arc<RwLock<String>>`,
        // so a single `write()` here propagates to both transports.
        let mut guard = self
            .inner
            .api_token
            .write()
            .unwrap_or_else(|p| p.into_inner());
        *guard = new_token;
        Ok(())
    }
}

/// Optional parameters for [`AudD::recognize_with`].
#[derive(Debug, Default)]
pub struct RecognizeOptions<'a> {
    /// Metadata services to fetch on a match (`apple_music`, `spotify`,
    /// `deezer`, `musicbrainz`).
    pub return_metadata: Option<&'a [String]>,
    /// ISO country code for Apple Music / Spotify market scoping.
    pub market: Option<&'a str>,
    /// Per-call timeout override.
    pub timeout: Option<Duration>,
    /// Additional form fields the typed options don't cover. Typed
    /// fields win on collision.
    pub extra_parameters: Option<&'a HashMap<String, String>>,
}

/// Optional parameters for [`AudD::recognize_enterprise`].
///
/// The server splits the file into 12-second chunks and counts one request
/// per chunk it recognizes. `every` and `skip` choose which chunks those are:
/// `every: Some(1), skip: Some(4)` recognizes the first 12 seconds, skips the
/// next 48, recognizes 12 again, and so on. `limit` caps how many chunks are
/// recognized in total.
#[derive(Debug, Default)]
pub struct EnterpriseOptions<'a> {
    /// Metadata services to return (`apple_music`, `deezer`, `musicbrainz`).
    pub return_metadata: Option<&'a [String]>,
    /// Number of 12-second chunks skipped after each run of recognized
    /// chunks.
    pub skip: Option<i64>,
    /// Number of 12-second chunks recognized in a row before `skip` applies.
    pub every: Option<i64>,
    /// Upper bound on the number of chunks the server recognizes.
    pub limit: Option<i64>,
    /// Seconds of the file to skip before the first chunk. Don't combine with
    /// `use_timecode`.
    pub skip_first_seconds: Option<i64>,
    /// When `true`, the server uses the time in the URL's `t`,
    /// `time_continue` or `start` parameter, if there is one, as
    /// `skip_first_seconds`. Don't combine with `skip_first_seconds`.
    pub use_timecode: Option<bool>,
    /// Whether to compute precise per-segment offsets. Defaults on: leaving
    /// this unset (`None`) sends `accurate_offsets=true` so each match's
    /// `start_seconds`/`end_seconds` are precise. Set `Some(false)` to opt out.
    pub accurate_offsets: Option<bool>,
    /// Per-call timeout override.
    pub timeout: Option<Duration>,
    /// Additional form fields the typed options don't cover. Typed
    /// fields win on collision.
    pub extra_parameters: Option<&'a HashMap<String, String>>,
}

fn build_enterprise_fields(
    return_str: Option<&str>,
    opts: &EnterpriseOptions<'_>,
) -> Vec<(&'static str, String)> {
    let mut fields: Vec<(&'static str, String)> = Vec::new();
    if let Some(r) = return_str {
        fields.push(("return", r.to_string()));
    }
    if let Some(v) = opts.skip {
        fields.push(("skip", v.to_string()));
    }
    if let Some(v) = opts.every {
        fields.push(("every", v.to_string()));
    }
    if let Some(v) = opts.limit {
        fields.push(("limit", v.to_string()));
    }
    if let Some(v) = opts.skip_first_seconds {
        fields.push(("skip_first_seconds", v.to_string()));
    }
    if let Some(v) = opts.use_timecode {
        fields.push((
            "use_timecode",
            if v { "true".into() } else { "false".into() },
        ));
    }
    // Accurate offsets default on: an unset (`None`) option sends
    // `accurate_offsets=true` so `start_seconds`/`end_seconds` are precise.
    let accurate = opts.accurate_offsets.unwrap_or(true);
    fields.push((
        "accurate_offsets",
        if accurate {
            "true".into()
        } else {
            "false".into()
        },
    ));
    fields
}

fn decode_recognize(resp: HttpResponse) -> Result<Option<RecognitionResult>, AudDError> {
    let body = decode_or_raise(resp, /* custom_catalog_context = */ false)?;
    let result = match body.get("result") {
        // A list has all the matches in a custom catalog (`all=true`): the first one counts.
        Some(Value::Array(matches)) => matches.first(),
        result => result,
    };
    // `null` means no match; so does any other non-object `result`.
    let Some(result) = result.filter(|r| r.is_object()) else {
        return Ok(None);
    };
    let rr: RecognitionResult =
        serde_json::from_value(result.clone()).map_err(|e| AudDError::Serialization {
            message: format!("could not parse recognize result: {e}"),
            raw_text: result.to_string(),
        })?;
    Ok(Some(rr))
}

fn decode_enterprise(resp: HttpResponse) -> Result<Vec<EnterpriseMatch>, AudDError> {
    let body = decode_or_raise(resp, /* custom_catalog_context = */ false)?;
    // A non-list `result` holds no matches; chunks that don't decode are
    // skipped.
    let chunks: Vec<EnterpriseChunkResult> =
        lenient_list(body.get("result").cloned().unwrap_or(Value::Null));
    // Each chunk's `offset` anchors its songs in the user's file. Stamp every
    // song's file-relative start/end seconds from the chunk base, then flatten
    // the songs across all chunks into one list.
    let mut out: Vec<EnterpriseMatch> = Vec::new();
    for mut chunk in chunks {
        chunk.anchor_song_offsets();
        out.extend(chunk.songs);
    }
    Ok(out)
}

/// Send a request, again if it fails, and emit its events.
pub(crate) async fn request<R, Fut>(
    inner: &AudDInner,
    method: &str,
    url: &str,
    policy: RetryPolicy,
    attempt: impl FnMut() -> Fut + Send,
) -> Result<R, AudDError>
where
    R: AsRef<HttpResponse>,
    Fut: Future<Output = Result<R, AudDError>> + Send,
{
    let started = inner.emit_request(method, url);
    let resp = retry_async(attempt, policy).await;
    match &resp {
        Ok(resp) => inner.emit_response(method, url, started, resp.as_ref()),
        Err(e) => inner.emit_exception(method, url, started, e),
    }
    resp
}

/// Inspect a response and either return its body or raise the appropriate
/// typed error.
pub(crate) fn decode_or_raise(
    resp: HttpResponse,
    custom_catalog_context: bool,
) -> Result<Value, AudDError> {
    let HttpResponse {
        json_body,
        http_status,
        request_id,
        raw_text,
    } = resp;

    let Some(mut body) = json_body else {
        if custom_catalog_context && http_status == HTTP_TOO_LARGE {
            let message = "HTTP 413: the file is too large to upload. \
                Pass its URL instead, and our server downloads it";
            return Err(AudDError::Api {
                code: 0,
                message: message.to_string(),
                kind: ErrorKind::InvalidAudio,
                http_status,
                request_id,
                requested_params: HashMap::new(),
                request_method: None,
                branded_message: None,
                raw_response: Value::Null,
            });
        }
        if http_status >= HTTP_CLIENT_ERROR_FLOOR {
            return Err(AudDError::Server {
                http_status,
                message: format!("HTTP {http_status} with non-JSON response body"),
                request_id,
                raw_response: raw_text,
            });
        }
        return Err(AudDError::Serialization {
            message: "Unparseable response".to_string(),
            raw_text,
        });
    };

    maybe_warn_and_strip(&mut body);

    let status = body.get("status").and_then(Value::as_str);
    if status == Some("error") {
        return Err(raise_from_error_response(
            &body,
            http_status,
            request_id,
            custom_catalog_context,
        ));
    }
    if status == Some("success") {
        // A deprecated parameter: the normal result, and a `warning` next to it.
        if is_deprecation(body.get("warning")) {
            log_deprecation(body.get("warning"));
        }
        return Ok(body);
    }
    Err(AudDError::Server {
        http_status,
        message: format!("Unexpected response status: {status:?}"),
        request_id,
        raw_response: body.to_string(),
    })
}

/// If the body carries a code-51 deprecation warning + a usable result, emit a
/// `tracing::warn!` and rewrite the body to look like a normal success
/// response.
fn maybe_warn_and_strip(body: &mut Value) {
    let result_is_usable = body.get("result").is_some_and(|r| !r.is_null());
    if !(is_deprecation(body.get("error")) && result_is_usable) {
        return;
    }
    log_deprecation(body.get("error"));
    if let Some(obj) = body.as_object_mut() {
        obj.remove("error");
        obj.insert("status".into(), Value::String("success".into()));
    }
}

/// `true` for an `error` or `warning` object with the deprecation code.
fn is_deprecation(detail: Option<&Value>) -> bool {
    detail
        .and_then(|d| d.get("error_code"))
        .and_then(Value::as_i64)
        .is_some_and(|c| c == i64::from(DEPRECATED_PARAMS_CODE))
}

fn log_deprecation(detail: Option<&Value>) {
    let msg = detail
        .and_then(|d| d.get("error_message"))
        .and_then(Value::as_str)
        .unwrap_or("Deprecated parameter used");
    tracing::warn!(target: "audd", code = DEPRECATED_PARAMS_CODE, "{msg}");
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn resp_ok(body: Value) -> HttpResponse {
        HttpResponse {
            json_body: Some(body.clone()),
            http_status: 200,
            request_id: None,
            raw_text: body.to_string(),
        }
    }

    #[test]
    fn decode_recognize_success() {
        let body = json!({
            "status": "success",
            "result": {"timecode": "00:01", "artist": "X", "title": "Y"}
        });
        let r = decode_recognize(resp_ok(body)).unwrap().unwrap();
        assert_eq!(r.artist.as_deref(), Some("X"));
    }

    #[test]
    fn decode_recognize_no_match() {
        let body = json!({"status": "success", "result": null});
        let r = decode_recognize(resp_ok(body)).unwrap();
        assert!(r.is_none());
    }

    #[test]
    fn decode_recognize_error() {
        let body = json!({
            "status": "error",
            "error": {"error_code": 900, "error_message": "bad"}
        });
        let e = decode_recognize(resp_ok(body)).unwrap_err();
        assert!(e.is_authentication());
    }

    #[test]
    fn http_5xx_with_html_is_server_error() {
        let r = HttpResponse {
            json_body: None,
            http_status: 502,
            request_id: None,
            raw_text: "<html>bad gateway</html>".to_string(),
        };
        let e = decode_or_raise(r, false).unwrap_err();
        match e {
            AudDError::Server { http_status, .. } => assert_eq!(http_status, 502),
            other => panic!("not Server: {other:?}"),
        }
    }

    #[test]
    fn http_2xx_with_garbage_is_serialization_error() {
        let r = HttpResponse {
            json_body: None,
            http_status: 200,
            request_id: None,
            raw_text: "not json".to_string(),
        };
        let e = decode_or_raise(r, false).unwrap_err();
        assert!(matches!(e, AudDError::Serialization { .. }));
    }

    #[test]
    fn code_51_passes_through_with_result() {
        let body = json!({
            "status": "error",
            "error": {"error_code": 51, "error_message": "deprecated param X"},
            "result": {"timecode": "00:01", "artist": "X", "title": "Y"}
        });
        let r = decode_recognize(resp_ok(body)).unwrap().unwrap();
        assert_eq!(r.artist.as_deref(), Some("X"));
    }

    #[test]
    fn code_51_without_result_raises() {
        let body = json!({
            "status": "error",
            "error": {"error_code": 51, "error_message": "deprecated"},
            "result": null
        });
        let e = decode_recognize(resp_ok(body)).unwrap_err();
        assert!(e.is_invalid_request());
    }

    /// Runs `f` and returns the texts of the warnings it logs.
    fn warnings_from(f: impl FnOnce()) -> Vec<String> {
        use std::sync::Mutex;
        use tracing::field::{Field, Visit};
        use tracing::span::{Attributes, Id, Record};
        use tracing::{Event, Level, Metadata, Subscriber};

        struct Sink(Arc<Mutex<Vec<String>>>);
        struct Text(String);
        impl Visit for Text {
            fn record_debug(&mut self, field: &Field, value: &dyn std::fmt::Debug) {
                if field.name() == "message" {
                    self.0 = format!("{value:?}");
                }
            }
        }
        impl Subscriber for Sink {
            fn enabled(&self, metadata: &Metadata<'_>) -> bool {
                *metadata.level() == Level::WARN
            }
            fn new_span(&self, _: &Attributes<'_>) -> Id {
                Id::from_u64(1)
            }
            fn record(&self, _: &Id, _: &Record<'_>) {}
            fn record_follows_from(&self, _: &Id, _: &Id) {}
            fn event(&self, event: &Event<'_>) {
                let mut text = Text(String::new());
                event.record(&mut text);
                self.0.lock().unwrap().push(text.0);
            }
            fn enter(&self, _: &Id) {}
            fn exit(&self, _: &Id) {}
        }

        let seen = Arc::new(Mutex::new(Vec::new()));
        tracing::subscriber::with_default(Sink(Arc::clone(&seen)), f);
        let seen = seen.lock().unwrap();
        seen.clone()
    }

    // The API answers a request with a deprecated parameter with its normal
    // result, or with none, and a `warning` next to it.
    #[test]
    fn warning_51_next_to_a_result_is_logged() {
        for result in [json!({"timecode": "00:01", "artist": "X"}), Value::Null] {
            let body = json!({
                "status": "success",
                "result": result,
                "warning": {"error_code": 51, "error_message": "use another one"}
            });
            let seen = warnings_from(|| {
                let r = decode_recognize(resp_ok(body)).unwrap();
                assert_eq!(r.is_some(), !result.is_null());
            });
            assert_eq!(seen, ["use another one"]);
        }
    }

    #[test]
    fn other_warnings_are_not_logged_as_a_deprecation() {
        for warning in [
            json!({"error_code": 52, "error_message": "x"}),
            json!("text"),
            Value::Null,
        ] {
            let body = json!({"status": "success", "result": null, "warning": warning});
            let seen = warnings_from(|| {
                assert!(decode_recognize(resp_ok(body)).unwrap().is_none());
            });
            assert_eq!(seen, Vec::<String>::new());
        }
    }

    // 24 + 9020 / 1000 is 33.019999999999996 in floating point.
    #[test]
    #[allow(clippy::float_cmp)]
    fn enterprise_positions_are_exact_to_the_millisecond() {
        let body = json!({
            "status": "success",
            "result": [
                {"offset": "00:24", "songs": [{"title": "T", "start_offset": 9020, "end_offset": 9980}]}
            ]
        });
        let v = decode_enterprise(resp_ok(body)).unwrap();
        assert_eq!(v[0].start_seconds, Some(33.02));
        assert_eq!(v[0].end_seconds, Some(33.98));
    }

    // A match from a custom catalog can come without an end_offset. An end of
    // 0 would be before the start.
    #[test]
    #[allow(clippy::float_cmp)]
    fn without_an_end_offset_the_end_is_unknown() {
        let body = json!({
            "status": "success",
            "result": [
                {"offset": "00:24", "songs": [
                    {"audio_id": 7, "start_offset": 1},
                    {"audio_id": 8, "start_offset": 1, "end_offset": 0}
                ]}
            ]
        });
        let v = decode_enterprise(resp_ok(body)).unwrap();
        assert_eq!(v.len(), 2);
        for m in &v {
            assert_eq!(m.start_seconds, Some(24.001));
            assert_eq!(m.end_seconds, None);
        }
    }

    #[test]
    fn enterprise_decode() {
        let body = json!({
            "status": "success",
            "result": [
                {"songs": [{"score": 80, "timecode": "00:01"}], "offset": "00:00"}
            ]
        });
        let v = decode_enterprise(resp_ok(body)).unwrap();
        assert_eq!(v.len(), 1);
        assert_eq!(v[0].score, Some(80));
    }

    #[test]
    fn non_object_recognize_result_is_no_match() {
        for result in [json!([]), json!("x"), json!(3)] {
            let body = json!({"status": "success", "result": result});
            assert!(decode_recognize(resp_ok(body)).unwrap().is_none());
        }
    }

    #[test]
    fn enterprise_decode_skips_bad_entries() {
        let body = json!({"status": "success", "result": {}});
        assert_eq!(
            decode_enterprise(resp_ok(body)).unwrap(),
            Vec::<EnterpriseMatch>::new()
        );

        let body = json!({
            "status": "success",
            "result": [
                "bad chunk",
                {"offset": "00:00", "songs": ["bad", {"score": 90, "title": "kept"}, 7]}
            ]
        });
        let v = decode_enterprise(resp_ok(body)).unwrap();
        assert_eq!(v.len(), 1);
        assert_eq!(v[0].title.as_deref(), Some("kept"));
    }

    #[test]
    fn enterprise_decode_anchors_offsets_in_file() {
        // Two chunks: the first anchored at "00:01:00" with a song whose
        // fragment-relative offsets are 4200/11800 ms → 64.2 / 71.8 s in the
        // file. The second chunk carries no parseable offset → None.
        let body = json!({
            "status": "success",
            "result": [
                {
                    "offset": "00:01:00",
                    "songs": [{
                        "score": 95,
                        "timecode": "00:01:04",
                        "start_offset": 4200,
                        "end_offset": 11800
                    }]
                },
                {
                    "offset": "",
                    "songs": [{
                        "score": 80,
                        "start_offset": 1000,
                        "end_offset": 2000
                    }]
                }
            ]
        });
        let v = decode_enterprise(resp_ok(body)).unwrap();
        assert_eq!(v.len(), 2);
        assert_eq!(v[0].start_seconds, Some(64.2));
        assert_eq!(v[0].end_seconds, Some(71.8));
        // Absent/unparseable chunk offset → no file anchor.
        assert_eq!(v[1].start_seconds, None);
        assert_eq!(v[1].end_seconds, None);
    }

    #[test]
    fn enterprise_default_request_sends_accurate_offsets_true() {
        // A default/unset EnterpriseOptions must send accurate_offsets=true so
        // start_seconds/end_seconds come back precise.
        let opts = EnterpriseOptions::default();
        let fields = build_enterprise_fields(None, &opts);
        assert!(fields
            .iter()
            .any(|(k, v)| *k == "accurate_offsets" && v == "true"));
    }

    #[test]
    fn enterprise_explicit_accurate_offsets_false_opts_out() {
        let opts = EnterpriseOptions {
            accurate_offsets: Some(false),
            ..Default::default()
        };
        let fields = build_enterprise_fields(None, &opts);
        assert!(fields
            .iter()
            .any(|(k, v)| *k == "accurate_offsets" && v == "false"));
    }

    /// Serializes env-var-mutating tests in this module so they don't race
    /// against each other (or against any other env-touching test that grows
    /// up around them). `std::env::set_var` is process-global.
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    /// Take the lock, snapshot `AUDD_API_TOKEN`, set it (or unset it), and
    /// restore on drop — keeps test ordering hygienic.
    struct EnvGuard {
        prev: Option<String>,
        _lock: std::sync::MutexGuard<'static, ()>,
    }

    impl EnvGuard {
        fn new(value: Option<&str>) -> Self {
            let lock = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
            let prev = std::env::var(TOKEN_ENV_VAR).ok();
            // SAFETY: We hold the cross-test mutex, so no other audd test can
            // observe a half-mutated env in this process.
            unsafe {
                if let Some(v) = value {
                    std::env::set_var(TOKEN_ENV_VAR, v);
                } else {
                    std::env::remove_var(TOKEN_ENV_VAR);
                }
            }
            Self { prev, _lock: lock }
        }
    }

    impl Drop for EnvGuard {
        fn drop(&mut self) {
            // SAFETY: Mirror of the set in `new`.
            unsafe {
                if let Some(v) = self.prev.take() {
                    std::env::set_var(TOKEN_ENV_VAR, v);
                } else {
                    std::env::remove_var(TOKEN_ENV_VAR);
                }
            }
        }
    }

    #[test]
    fn from_env_picks_up_audd_api_token() {
        let _g = EnvGuard::new(Some("env-tok"));
        let audd = AudD::from_env().expect("AUDD_API_TOKEN was set");
        assert_eq!(audd.api_token(), "env-tok");
    }

    #[test]
    fn try_new_falls_back_to_env_when_empty() {
        let _g = EnvGuard::new(Some("env-tok-2"));
        let audd = AudD::try_new("").expect("env fallback should succeed");
        assert_eq!(audd.api_token(), "env-tok-2");
    }

    #[test]
    fn try_new_uses_explicit_over_env() {
        let _g = EnvGuard::new(Some("env-tok-3"));
        let audd = AudD::try_new("explicit").expect("explicit token wins");
        assert_eq!(audd.api_token(), "explicit");
    }

    #[test]
    fn from_env_errors_when_missing() {
        let _g = EnvGuard::new(None);
        let err = AudD::from_env().expect_err("no token => Configuration error");
        match err {
            AudDError::Configuration { message } => {
                assert!(
                    message.contains("dashboard.audd.io"),
                    "expected dashboard URL hint in: {message}"
                );
                assert!(message.contains(TOKEN_ENV_VAR));
            }
            other => panic!("expected Configuration, got {other:?}"),
        }
    }

    // ----- set_api_token thread-safe rotation -----

    #[test]
    fn set_api_token_rotates() {
        let audd = AudD::new("orig");
        assert_eq!(audd.api_token(), "orig");
        audd.set_api_token("new").unwrap();
        assert_eq!(audd.api_token(), "new");
    }

    #[test]
    fn set_api_token_rejects_empty() {
        let audd = AudD::new("orig");
        let err = audd.set_api_token("").unwrap_err();
        match err {
            AudDError::Configuration { message } => {
                assert!(message.to_lowercase().contains("non-empty"));
            }
            other => panic!("expected Configuration, got {other:?}"),
        }
        // Token unchanged on rejection.
        assert_eq!(audd.api_token(), "orig");
    }

    #[test]
    fn set_api_token_concurrent_does_not_panic() {
        // Smoke test: a few threads racing on rotate + read shouldn't deadlock
        // or panic. Final value must be one of the rotations.
        use std::sync::Arc as StdArc;
        use std::thread;
        let audd = StdArc::new(AudD::new("t0"));
        let mut handles = Vec::new();
        for i in 0..8 {
            let a = StdArc::clone(&audd);
            handles.push(thread::spawn(move || {
                for _ in 0..50 {
                    a.set_api_token(format!("t{i}")).unwrap();
                    let _ = a.api_token();
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        let final_tok = audd.api_token();
        assert!(
            final_tok.starts_with('t') && final_tok.len() <= 3,
            "unexpected final token: {final_tok}"
        );
    }

    // ----- AudDEvent / on_event hook -----

    #[test]
    fn emit_event_invokes_registered_hook() {
        use std::sync::Mutex;
        let captured: Arc<Mutex<Vec<AudDEvent>>> = Arc::new(Mutex::new(Vec::new()));
        let captured_for_hook = Arc::clone(&captured);
        let hook: OnEventHook = Arc::new(move |e: &AudDEvent| {
            captured_for_hook.lock().unwrap().push(e.clone());
        });
        let audd = AudD::builder("test").on_event(hook).build().unwrap();
        let ev = AudDEvent {
            kind: EventKind::Request,
            method: "recognize".into(),
            url: "https://api.audd.io/".into(),
            request_id: None,
            http_status: None,
            elapsed: Duration::from_millis(0),
            error_code: None,
            extras: HashMap::new(),
        };
        audd.inner.emit_event(&ev);
        let got = captured.lock().unwrap();
        assert_eq!(got.len(), 1);
        assert_eq!(got[0].method, "recognize");
        assert_eq!(got[0].kind, EventKind::Request);
    }

    #[test]
    fn emit_event_swallows_panic_in_hook() {
        let hook: OnEventHook = Arc::new(|_e: &AudDEvent| panic!("hook panicked"));
        let audd = AudD::builder("test").on_event(hook).build().unwrap();
        let ev = AudDEvent {
            kind: EventKind::Response,
            method: "recognize".into(),
            url: "https://api.audd.io/".into(),
            request_id: Some("req-1".into()),
            http_status: Some(200),
            elapsed: Duration::from_millis(5),
            error_code: None,
            extras: HashMap::new(),
        };
        // Must not panic the test runner.
        audd.inner.emit_event(&ev);
    }

    #[test]
    fn audd_event_no_token_field() {
        // Sanity: AudDEvent has no field that would carry the api_token. Asserting
        // on its Debug rendering ensures we don't accidentally surface secrets via
        // the inspection path.
        let ev = AudDEvent {
            kind: EventKind::Request,
            method: "recognize".into(),
            url: "https://api.audd.io/".into(),
            request_id: None,
            http_status: None,
            elapsed: Duration::from_secs(0),
            error_code: None,
            extras: HashMap::new(),
        };
        let s = format!("{ev:?}");
        assert!(!s.to_lowercase().contains("api_token"));
        assert!(!s.to_lowercase().contains("token"));
    }
}
