//! HTTP transport. Thin async wrapper around `reqwest::Client`.

use std::sync::{Arc, RwLock};
use std::time::Duration;

use reqwest::multipart::Form;
use reqwest::Client;
use serde_json::Value;

use crate::errors::AudDError;
use crate::user_agent::user_agent;

const DEFAULT_CONNECT_TIMEOUT_SECS: u64 = 30;
const DEFAULT_READ_TIMEOUT_SECS: u64 = 60;
const ENTERPRISE_READ_TIMEOUT_SECS: u64 = 3600;

/// One HTTP response, normalized for the rest of the SDK.
#[derive(Debug, Clone)]
pub(crate) struct HttpResponse {
    /// Parsed JSON body (`None` when the body wasn't valid JSON).
    pub(crate) json_body: Option<Value>,
    /// HTTP status the server returned.
    pub(crate) http_status: u16,
    /// `x-request-id` header value, if any.
    pub(crate) request_id: Option<String>,
    /// Original response body for diagnostic plumbing.
    pub(crate) raw_text: String,
}

impl AsRef<HttpResponse> for HttpResponse {
    fn as_ref(&self) -> &HttpResponse {
        self
    }
}

/// One response to a request for a file.
#[derive(Debug)]
pub(crate) struct FileResponse {
    /// The bytes. `None` for an error, any other JSON, or a web page: `head` has the text then.
    pub(crate) file: Option<Vec<u8>>,
    pub(crate) head: HttpResponse,
    /// `Content-Type` without parameters, such as `text/csv`.
    pub(crate) content_type: String,
    pub(crate) content_disposition: String,
}

impl AsRef<HttpResponse> for FileResponse {
    fn as_ref(&self) -> &HttpResponse {
        &self.head
    }
}

#[derive(Clone)]
pub(crate) struct HttpClient {
    inner: Client,
    /// Shared, mutable api_token. Wrapped so [`AudD::set_api_token`] can rotate
    /// it from `&self` while in-flight requests still see a stable snapshot.
    /// Cloning `HttpClient` clones the `Arc`, so all sibling clients (standard
    /// + enterprise) share one `RwLock` — one `set_api_token` updates them all.
    api_token: Arc<RwLock<String>>,
    /// Whether we own the inner `Client` (and should disregard explicit close
    /// when the caller injected their own).
    owned: bool,
}

impl std::fmt::Debug for HttpClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HttpClient")
            .field("inner", &self.inner)
            .field("api_token", &"<redacted>")
            .field("owned", &self.owned)
            .finish()
    }
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum TimeoutProfile {
    Standard,
    Enterprise,
}

impl HttpClient {
    pub(crate) fn new(
        api_token: Arc<RwLock<String>>,
        profile: TimeoutProfile,
    ) -> Result<Self, AudDError> {
        let read_secs = match profile {
            TimeoutProfile::Standard => DEFAULT_READ_TIMEOUT_SECS,
            TimeoutProfile::Enterprise => ENTERPRISE_READ_TIMEOUT_SECS,
        };
        let mut builder = Client::builder()
            .user_agent(user_agent())
            .connect_timeout(Duration::from_secs(DEFAULT_CONNECT_TIMEOUT_SECS))
            .timeout(Duration::from_secs(read_secs));
        if matches!(profile, TimeoutProfile::Enterprise) {
            builder = builder.tcp_keepalive(Duration::from_secs(30));
        }
        let inner = builder.build().map_err(|e| AudDError::Connection {
            message: format!("failed to construct reqwest::Client: {e}"),
            source: Some(Box::new(e)),
        })?;
        Ok(Self {
            inner,
            api_token,
            owned: true,
        })
    }

    pub(crate) fn from_client(api_token: Arc<RwLock<String>>, client: Client) -> Self {
        Self {
            inner: client,
            api_token,
            owned: false,
        }
    }

    /// Snapshot the current api_token. Acquires a brief read lock per call.
    fn token_snapshot(&self) -> String {
        self.api_token
            .read()
            .map(|g| g.clone())
            .unwrap_or_else(|p| p.into_inner().clone())
    }

    pub(crate) async fn post_form(
        &self,
        url: &str,
        fields: &[(&str, String)],
        attached: Option<Form>,
        per_call_timeout: Option<Duration>,
    ) -> Result<HttpResponse, AudDError> {
        let resp = self
            .send_form(url, fields, attached, per_call_timeout)
            .await?;
        wrap(resp).await
    }

    /// Like [`Self::post_form`], for a response that should be a file.
    pub(crate) async fn post_form_for_file(
        &self,
        url: &str,
        fields: &[(&str, String)],
        per_call_timeout: Duration,
    ) -> Result<FileResponse, AudDError> {
        let resp = self
            .send_form(url, fields, None, Some(per_call_timeout))
            .await?;
        let content_type = header(&resp, "content-type").unwrap_or_default();
        let content_type = content_type.split(';').next().unwrap_or_default();
        let content_type = content_type.trim().to_lowercase();
        let content_disposition = header(&resp, "content-disposition").unwrap_or_default();
        let content_disposition = content_disposition.to_string();
        let is_file = resp.status().is_success()
            && !matches!(content_type.as_str(), "" | "application/json" | "text/html");
        let (head, file) = if is_file {
            let head = head_of(&resp);
            let bytes = resp.bytes().await.map_err(map_reqwest_error)?;
            (head, Some(bytes.into()))
        } else {
            (wrap(resp).await?, None)
        };
        Ok(FileResponse {
            file,
            head,
            content_type,
            content_disposition,
        })
    }

    async fn send_form(
        &self,
        url: &str,
        fields: &[(&str, String)],
        attached: Option<Form>,
        per_call_timeout: Option<Duration>,
    ) -> Result<reqwest::Response, AudDError> {
        let mut form = attached.unwrap_or_else(Form::new);
        form = form.text("api_token", self.token_snapshot());
        for (k, v) in fields {
            form = form.text((*k).to_string(), v.clone());
        }
        let mut req = self.inner.post(url).multipart(form);
        if let Some(t) = per_call_timeout {
            req = req.timeout(t);
        }
        req.send().await.map_err(map_reqwest_error)
    }

    /// Send a GET without the api_token. The only GET endpoint, `/longpoll/`,
    /// is authorized by its `category`, so the token never goes into a URL.
    pub(crate) async fn get(
        &self,
        url: &str,
        query: &[(&str, String)],
        per_call_timeout: Option<Duration>,
    ) -> Result<HttpResponse, AudDError> {
        send_get(&self.inner, url, query, per_call_timeout).await
    }

    pub(crate) fn close(&self) {
        // reqwest::Client manages its connection pool internally; if we own it we
        // can simply let it drop. There's no explicit close API. We expose this for
        // parity with `Drop` / `AudD::close`.
        let _ = self.owned;
    }
}

fn header<'a>(resp: &'a reqwest::Response, name: &str) -> Option<&'a str> {
    resp.headers().get(name)?.to_str().ok()
}

/// What's known about a response before its body is read.
fn head_of(resp: &reqwest::Response) -> HttpResponse {
    HttpResponse {
        json_body: None,
        http_status: resp.status().as_u16(),
        request_id: header(resp, "x-request-id").map(str::to_string),
        raw_text: String::new(),
    }
}

async fn wrap(resp: reqwest::Response) -> Result<HttpResponse, AudDError> {
    let head = head_of(&resp);
    let raw_text = resp.text().await.map_err(map_reqwest_error)?;
    let json_body: Option<Value> = if raw_text.is_empty() {
        None
    } else {
        serde_json::from_str(&raw_text).ok()
    };
    Ok(HttpResponse {
        json_body,
        raw_text,
        ..head
    })
}

async fn send_get(
    client: &Client,
    url: &str,
    query: &[(&str, String)],
    per_call_timeout: Option<Duration>,
) -> Result<HttpResponse, AudDError> {
    let mut req = client.get(url).query(query);
    if let Some(t) = per_call_timeout {
        req = req.timeout(t);
    }
    let resp = req.send().await.map_err(map_reqwest_error)?;
    wrap(resp).await
}

/// Wrap a transport error. reqwest puts the request URL into its error text;
/// the query string and any credentials are removed from it first, so the
/// message (and the boxed source) is safe to log.
pub(crate) fn map_reqwest_error(mut e: reqwest::Error) -> AudDError {
    if let Some(url) = e.url_mut() {
        redact_url(url);
    }
    let msg = e.to_string();
    AudDError::Connection {
        message: msg,
        source: Some(Box::new(e)),
    }
}

fn redact_url(url: &mut reqwest::Url) {
    url.set_query(None);
    url.set_fragment(None);
    // Both only fail for URLs that can't carry credentials in the first place.
    let _ = url.set_username("");
    let _ = url.set_password(None);
}

/// A simple bare HTTP client used by the tokenless `LongpollConsumer` — no
/// auth-token plumbing, just GETs.
#[derive(Debug, Clone)]
pub(crate) struct BareHttpClient {
    pub(crate) inner: Arc<Client>,
    #[allow(dead_code)] // Reserved for explicit-close semantics.
    pub(crate) owned: bool,
}

impl BareHttpClient {
    pub(crate) fn new() -> Result<Self, AudDError> {
        let inner = Client::builder()
            .user_agent(user_agent())
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(120))
            .build()
            .map_err(|e| AudDError::Connection {
                message: format!("failed to construct reqwest::Client: {e}"),
                source: Some(Box::new(e)),
            })?;
        Ok(Self {
            inner: Arc::new(inner),
            owned: true,
        })
    }

    pub(crate) fn from_client(client: Client) -> Self {
        Self {
            inner: Arc::new(client),
            owned: false,
        }
    }

    pub(crate) async fn get(
        &self,
        url: &str,
        query: &[(&str, String)],
        per_call_timeout: Option<Duration>,
    ) -> Result<HttpResponse, AudDError> {
        send_get(&self.inner, url, query, per_call_timeout).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn debug_output_has_no_token() {
        let audd = crate::AudD::new("debug-secret-token");
        let shown = format!("{audd:?}");
        assert!(!shown.contains("debug-secret-token"), "{shown}");
    }

    #[test]
    fn redact_url_drops_query_and_credentials() {
        let mut url = reqwest::Url::parse(
            "https://user:pass@api.audd.io/longpoll/?category=abc&api_token=x#f",
        )
        .unwrap();
        redact_url(&mut url);
        assert_eq!(url.as_str(), "https://api.audd.io/longpoll/");
    }

    #[tokio::test]
    async fn transport_error_text_has_no_query() {
        // Nothing listens on the port, so the GET fails with a connect error
        // whose text names the URL.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let client = Client::new();
        let err = send_get(
            &client,
            &format!("http://{addr}/longpoll/"),
            &[
                ("category", "abc123def".into()),
                ("api_token", "secret-value".into()),
            ],
            Some(Duration::from_secs(5)),
        )
        .await
        .unwrap_err();
        let shown = format!("{err} {err:?}");
        assert!(!shown.contains("secret-value"), "{shown}");
        assert!(!shown.contains("abc123def"), "{shown}");
        assert!(shown.contains("/longpoll/"), "{shown}");
    }
}
