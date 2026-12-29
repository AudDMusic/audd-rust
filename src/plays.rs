//! Past plays of your streams, and airplay reports.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures_core::Stream;
use serde_json::Value;

use crate::client::{decode_or_raise, AudDInner};
use crate::errors::{AudDError, ErrorKind};
use crate::http::{FileResponse, HttpResponse};
use crate::models::{lenient_list, StreamPlay, StreamPlaysPage, StreamReportFile, StreamReportRow};
use crate::retry::retry_async;
use crate::streams::{BoxStream, Streams};

/// The API gives up after 1 minute for plays and after 2 minutes for a report.
/// Every attempt waits a bit longer than that for the answer.
const PLAYS_TIMEOUT: Duration = Duration::from_secs(90);
const REPORT_TIMEOUT: Duration = Duration::from_secs(150);

const DAY: i64 = 86_400;

/// One request can ask for at most 92 days, so `plays` splits a longer range
/// into parts of 90 days. The last part is always longer than a day: a request
/// for the last 5 seconds would fail if the clock here is a bit fast, because
/// they would be in the API's future.
const PART: i64 = 90 * DAY;
const LAST_PART_MAX: i64 = 91 * DAY;

/// 100 years. A longer range is a mistake, such as 9999999999 for "no end".
const RANGE_MAX: i64 = 36_525 * DAY;

/// As seconds, a larger number is a time after the year 5000. As milliseconds,
/// it's any time since 1973.
const SECONDS_MAX: i64 = 100_000_000_000;

/// The order in which [`Streams::plays`] and [`Streams::plays_page`] return the
/// plays.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StreamPlaysOrder {
    /// The oldest plays first.
    #[default]
    Asc,
    /// The newest plays first.
    Desc,
}

impl StreamPlaysOrder {
    fn as_str(self) -> &'static str {
        match self {
            Self::Asc => "asc",
            Self::Desc => "desc",
        }
    }
}

/// Which plays [`Streams::plays`] and [`Streams::plays_page`] return. By
/// default, it's the last 24 hours of all your streams.
#[derive(Debug, Clone, Default)]
pub struct StreamPlaysOptions {
    radio_ids: Option<Vec<i64>>,
    from_time: Option<i64>,
    to_time: Option<i64>,
    order: Option<StreamPlaysOrder>,
    page_size: Option<i64>,
    extra_parameters: HashMap<String, String>,
}

impl StreamPlaysOptions {
    /// Only these streams. Leave it out for all of your streams, also the ones
    /// you've deleted.
    #[must_use]
    pub fn radio_ids(mut self, ids: impl IntoIterator<Item = i64>) -> Self {
        self.radio_ids = Some(ids.into_iter().collect());
        self
    }

    /// Plays that started at this time or later, in seconds since 1970. Without
    /// it, the range starts 24 hours before [`Self::to_time`].
    #[must_use]
    pub fn from_time(mut self, seconds: i64) -> Self {
        self.from_time = Some(seconds);
        self
    }

    /// Plays that started before this time, in seconds since 1970. Without it,
    /// the range ends now.
    #[must_use]
    pub fn to_time(mut self, seconds: i64) -> Self {
        self.to_time = Some(seconds);
        self
    }

    /// The oldest plays first (the default), or the newest.
    #[must_use]
    pub fn order(mut self, order: StreamPlaysOrder) -> Self {
        self.order = Some(order);
        self
    }

    /// How many plays are on a page, up to 1000 (100 by default). A larger
    /// number is faster, but if your callbacks have data from Apple Music or
    /// Spotify, 1000 plays can be 12 MB.
    #[must_use]
    pub fn page_size(mut self, plays: i64) -> Self {
        self.page_size = Some(plays);
        self
    }

    /// Additional form fields the typed options don't cover. Typed fields win
    /// on collision.
    #[must_use]
    pub fn extra_parameters(mut self, extra: &HashMap<String, String>) -> Self {
        self.extra_parameters.clone_from(extra);
        self
    }

    fn fields(&self, cursor: Option<&str>) -> Result<Vec<(&str, String)>, AudDError> {
        Ok(given_fields(
            &self.extra_parameters,
            [
                ("radio_id", radio_id_field(self.radio_ids.as_deref())?),
                ("from_time", time_field("from_time", self.from_time)?),
                ("to_time", time_field("to_time", self.to_time)?),
                ("order", self.order.map(|o| o.as_str().to_string())),
                ("limit", self.page_size.map(|n| n.to_string())),
                ("cursor", cursor.map(str::to_string)),
            ],
        ))
    }
}

/// What an airplay report is about. See [`Streams::report`] and
/// [`Streams::report_file`].
#[derive(Debug, Clone)]
pub struct StreamReportOptions {
    from_time: i64,
    to_time: i64,
    radio_ids: Option<Vec<i64>>,
    group_by: Option<String>,
    timezone: Option<String>,
    extra_parameters: HashMap<String, String>,
}

impl StreamReportOptions {
    /// Plays that started at `from_time` or later, and before `to_time`. Both
    /// are in seconds since 1970, and at most 92 days apart.
    #[must_use]
    pub fn new(from_time: i64, to_time: i64) -> Self {
        Self {
            from_time,
            to_time,
            radio_ids: None,
            group_by: None,
            timezone: None,
            extra_parameters: HashMap::new(),
        }
    }

    /// Only these streams. Leave it out for all of your streams, also the ones
    /// you've deleted.
    #[must_use]
    pub fn radio_ids(mut self, ids: impl IntoIterator<Item = i64>) -> Self {
        self.radio_ids = Some(ids.into_iter().collect());
        self
    }

    /// What has a row of its own: `stream,song,day` (the default),
    /// `stream,song`, `song,day` or `song`.
    #[must_use]
    pub fn group_by(mut self, group_by: impl Into<String>) -> Self {
        self.group_by = Some(group_by.into());
        self
    }

    /// The time zone for the days, such as `Europe/Berlin`. UTC by default.
    #[must_use]
    pub fn timezone(mut self, timezone: impl Into<String>) -> Self {
        self.timezone = Some(timezone.into());
        self
    }

    /// Additional form fields the typed options don't cover. Typed fields win
    /// on collision.
    #[must_use]
    pub fn extra_parameters(mut self, extra: &HashMap<String, String>) -> Self {
        self.extra_parameters.clone_from(extra);
        self
    }

    fn fields(&self, format: Option<&str>) -> Result<Vec<(&str, String)>, AudDError> {
        Ok(given_fields(
            &self.extra_parameters,
            [
                ("from_time", time_field("from_time", Some(self.from_time))?),
                ("to_time", time_field("to_time", Some(self.to_time))?),
                ("radio_id", radio_id_field(self.radio_ids.as_deref())?),
                ("group_by", self.group_by.clone()),
                ("timezone", self.timezone.clone()),
                ("format", format.map(str::to_string)),
            ],
        ))
    }
}

/// The format of the file that [`Streams::report_file`] returns.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StreamReportFormat {
    /// CSV.
    Csv,
    /// Excel.
    Xlsx,
}

impl StreamReportFormat {
    fn as_str(self) -> &'static str {
        match self {
            Self::Csv => "csv",
            Self::Xlsx => "xlsx",
        }
    }
}

/// The plays that [`Streams::plays`] goes through. Read them with
/// [`Self::next`], or as a [`Stream`].
pub struct StreamPlays {
    plays: BoxStream<Result<StreamPlay, AudDError>>,
}

impl StreamPlays {
    /// The next play, or `None` if there are no more. After an error, there are
    /// no more plays either.
    ///
    /// The next page is requested when it's needed, and nothing runs in the
    /// background. In `tokio::select!`, no play gets lost.
    pub async fn next(&mut self) -> Option<Result<StreamPlay, AudDError>> {
        std::future::poll_fn(|cx| self.plays.as_mut().poll_next(cx)).await
    }
}

impl Stream for StreamPlays {
    type Item = Result<StreamPlay, AudDError>;

    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        self.plays.as_mut().poll_next(cx)
    }
}

impl std::fmt::Debug for StreamPlays {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StreamPlays").finish_non_exhaustive()
    }
}

impl Streams<'_> {
    /// Go through all the plays of your streams in a time range, one after
    /// another. AudD stores the plays of all streams for 13 months, if the
    /// account has a callback URL (the first ones are from December 19, 2026).
    ///
    /// ```no_run
    /// # async fn run(audd: audd::AudD) -> Result<(), audd::AudDError> {
    /// use audd::StreamPlaysOptions;
    ///
    /// // From December 20, 2026, 00:00 UTC until now.
    /// let options = StreamPlaysOptions::default().radio_ids([7]).from_time(1_797_724_800);
    /// let mut plays = audd.streams().plays(options)?;
    /// while let Some(play) = plays.next().await {
    ///     let play = play?;
    ///     println!("{:?}: {:?}", play.timestamp, play.song.title);
    /// }
    /// # Ok(()) }
    /// ```
    ///
    /// The plays are requested page by page while you read. The range can be
    /// longer than the 92 days that one request can ask for.
    ///
    /// # Errors
    ///
    /// Returns [`AudDError`] for options that can't be right. Errors of the
    /// requests come from [`StreamPlays::next`].
    pub fn plays(&self, mut options: StreamPlaysOptions) -> Result<StreamPlays, AudDError> {
        let order = *options.order.get_or_insert_default();
        let page_size = *options.page_size.get_or_insert(100);
        // Wrong values are reported now, and not with the first play.
        options.fields(None)?;
        let end = options.to_time.unwrap_or_else(now);
        if options.from_time.is_some_and(|from| end - from > RANGE_MAX) {
            return Err(invalid(
                "from_time and to_time are more than 100 years apart. \
Leave out to_time for a range until now"
                    .to_string(),
            ));
        }
        // The cursor stands for these, and another value would be an error.
        let mut other_parameters = options.extra_parameters.clone();
        for name in ["radio_id", "from_time", "to_time", "order"] {
            other_parameters.remove(name);
        }
        let next_page = StreamPlaysOptions::default()
            .page_size(page_size)
            .extra_parameters(&other_parameters);
        let inner = self.inner.clone();
        Ok(StreamPlays {
            plays: Box::pin(async_stream::try_stream! {
                for (from, to) in parts_of(options.from_time, options.to_time, order, now()) {
                    options.from_time = from;
                    options.to_time = to;
                    let mut page = request_page(&inner, &options.fields(None)?).await?;
                    loop {
                        for play in page.plays {
                            yield play;
                        }
                        let Some(cursor) = page.next_cursor else { break };
                        page = request_page(&inner, &next_page.fields(Some(&cursor))?).await?;
                    }
                }
            }),
        })
    }

    /// Get one page of the plays of your streams. [`Self::plays`] goes through
    /// all the pages.
    ///
    /// For the next page, pass the [`StreamPlaysPage::next_cursor`] of the page
    /// before it as the `cursor`. You can leave out all the options then.
    ///
    /// # Errors
    ///
    /// Returns [`AudDError`] for options that can't be right, such as more than
    /// 92 days, and for transport/server failures.
    pub async fn plays_page(
        &self,
        options: StreamPlaysOptions,
        cursor: Option<&str>,
    ) -> Result<StreamPlaysPage, AudDError> {
        request_page(self.inner, &options.fields(cursor)?).await
    }

    /// Count how often each song was played on your streams.
    ///
    /// ```no_run
    /// # async fn run(audd: audd::AudD) -> Result<(), audd::AudDError> {
    /// use audd::StreamReportOptions;
    ///
    /// // A week from December 20, 2026, 00:00 UTC.
    /// let options = StreamReportOptions::new(1_797_724_800, 1_798_329_600).group_by("song");
    /// for row in audd.streams().report(options).await? {
    ///     println!("{} {} — {}", row.plays, row.artist, row.title);
    /// }
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Returns [`AudDError`] for options that can't be right, and for
    /// transport/server failures.
    pub async fn report(
        &self,
        options: StreamReportOptions,
    ) -> Result<Vec<StreamReportRow>, AudDError> {
        let fields = options.fields(None)?;
        let mut result =
            request_json(self.inner, "getStreamReport", &fields, REPORT_TIMEOUT).await?;
        let rows = result.get_mut("rows").map(Value::take);
        Ok(lenient_list(rows.unwrap_or_default()))
    }

    /// Get a report as a CSV or Excel file.
    ///
    /// ```no_run
    /// # async fn run(audd: audd::AudD) -> Result<(), Box<dyn std::error::Error>> {
    /// use audd::{StreamReportFormat, StreamReportOptions};
    ///
    /// let options = StreamReportOptions::new(1_797_724_800, 1_798_329_600);
    /// let file = audd.streams().report_file(options, StreamReportFormat::Xlsx).await?;
    /// std::fs::write(&file.filename, &file.content)?;
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Same as [`Self::report`], and [`AudDError::Serialization`] if the answer
    /// isn't a file.
    pub async fn report_file(
        &self,
        options: StreamReportOptions,
        format: StreamReportFormat,
    ) -> Result<StreamReportFile, AudDError> {
        let format = format.as_str();
        let fields = options.fields(Some(format))?;
        let url = format!("{}/getStreamReport/", self.inner.api_base);
        let resp = request(self.inner, "getStreamReport", &url, || {
            let http = &self.inner.http;
            http.post_form_for_file(&url, &fields, REPORT_TIMEOUT)
        })
        .await?;
        let Some(content) = resp.file else {
            return Err(not_a_file(resp, format));
        };
        let mut filename = name_in(&resp.content_disposition).to_string();
        if filename.is_empty() {
            filename = format!("audd-airplay.{format}");
        }
        Ok(StreamReportFile { filename, content })
    }
}

/// The parts of a time range that `plays` asks for, in the order of the plays.
fn parts_of(
    from: Option<i64>,
    to: Option<i64>,
    order: StreamPlaysOrder,
    now: i64,
) -> Vec<(Option<i64>, Option<i64>)> {
    let Some(mut from) = from else {
        return vec![(None, to)];
    };
    let end = to.unwrap_or(now);
    let mut parts = Vec::new();
    while end - from > LAST_PART_MAX {
        parts.push((Some(from), Some(from + PART)));
        from += PART;
    }
    parts.push((Some(from), to));
    if order == StreamPlaysOrder::Desc {
        parts.reverse();
    }
    parts
}

/// Seconds since 1970.
fn now() -> i64 {
    let since_1970 = SystemTime::now().duration_since(UNIX_EPOCH);
    i64::try_from(since_1970.unwrap_or_default().as_secs()).unwrap_or_default()
}

/// The form fields: the extra ones, and the typed ones that have a value.
fn given_fields<'a, const N: usize>(
    extra: &'a HashMap<String, String>,
    typed: [(&'a str, Option<String>); N],
) -> Vec<(&'a str, String)> {
    let mut fields: BTreeMap<&str, String> = extra
        .iter()
        .map(|(name, value)| (name.as_str(), value.clone()))
        .collect();
    fields.extend(
        typed
            .into_iter()
            .filter_map(|(name, value)| Some((name, value?))),
    );
    fields.into_iter().collect()
}

/// The IDs with commas between them.
fn radio_id_field(ids: Option<&[i64]>) -> Result<Option<String>, AudDError> {
    let Some(ids) = ids else {
        return Ok(None);
    };
    if ids.is_empty() {
        return Err(invalid(
            "radio_ids is empty. Leave it out to ask for all of your streams".to_string(),
        ));
    }
    let ids: Vec<String> = ids.iter().map(ToString::to_string).collect();
    Ok(Some(ids.join(",")))
}

fn time_field(name: &str, seconds: Option<i64>) -> Result<Option<String>, AudDError> {
    if let Some(s) = seconds.filter(|s| !(-SECONDS_MAX..=SECONDS_MAX).contains(s)) {
        return Err(invalid(format!(
            "{name} is {s}. Is that in milliseconds? It has to be in seconds since 1970"
        )));
    }
    Ok(seconds.map(|s| s.to_string()))
}

fn invalid(message: String) -> AudDError {
    AudDError::Api {
        code: 0,
        message,
        kind: ErrorKind::InvalidRequest,
        http_status: 0,
        request_id: None,
        requested_params: HashMap::new(),
        request_method: None,
        branded_message: None,
        raw_response: Value::Null,
    }
}

async fn request_page(
    inner: &AudDInner,
    fields: &[(&str, String)],
) -> Result<StreamPlaysPage, AudDError> {
    let result = request_json(inner, "getStreamPlays", fields, PLAYS_TIMEOUT).await?;
    // A result that isn't an object is a page without plays.
    Ok(serde_json::from_value(result).unwrap_or_default())
}

/// Send a request, and return the `result` of the answer.
async fn request_json(
    inner: &AudDInner,
    method: &str,
    fields: &[(&str, String)],
    timeout: Duration,
) -> Result<Value, AudDError> {
    let url = format!("{}/{method}/", inner.api_base);
    let resp = request(inner, method, &url, || {
        inner.http.post_form(&url, fields, None, Some(timeout))
    })
    .await?;
    let mut body = decode_or_raise(resp, false)?;
    let result = body.get_mut("result").map(Value::take);
    Ok(result.unwrap_or_default())
}

/// Send a request, again if it fails, and emit its events.
async fn request<R, Fut>(
    inner: &AudDInner,
    method: &str,
    url: &str,
    attempt: impl FnMut() -> Fut + Send,
) -> Result<R, AudDError>
where
    R: AsRef<HttpResponse>,
    Fut: Future<Output = Result<R, AudDError>> + Send,
{
    let started = inner.emit_request(method, url);
    let resp = retry_async(attempt, inner.read_policy()).await;
    match &resp {
        Ok(resp) => inner.emit_response(method, url, started, resp.as_ref()),
        Err(e) => inner.emit_exception(method, url, started, e),
    }
    resp
}

/// The error for an answer that should have been a file.
fn not_a_file(resp: FileResponse, format: &str) -> AudDError {
    let http_status = resp.head.http_status;
    let raw_text = resp.head.raw_text.clone();
    match decode_or_raise(resp.head, false) {
        Err(e) if e.is_api() || http_status >= 400 => e,
        _ => {
            let got = match resp.content_type.as_str() {
                "" => "no content type",
                content_type => content_type,
            };
            AudDError::Serialization {
                message: format!("expected a {format} file, got {got}"),
                raw_text,
            }
        }
    }
}

/// The file name in a `Content-Disposition` header, without the folders in front
/// of it. Empty if there's none.
fn name_in(content_disposition: &str) -> &str {
    let name = content_disposition
        .split(';')
        .find_map(|part| part.trim().strip_prefix("filename="))
        .unwrap_or_default();
    let name = name.trim_matches('"').rsplit(['/', '\\']).next();
    name.unwrap_or_default().trim_matches(['.', ' '])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_range_until_now_is_split_when_it_is_longer_than_91_days() {
        let now = 1_800_000_000;
        for (length, borders) in [
            (90 * DAY + 5, vec![]),
            (91 * DAY, vec![]),
            (91 * DAY + 1, vec![90]),
            (180 * DAY + 5, vec![90]),
            (181 * DAY, vec![90]),
            (181 * DAY + 1, vec![90, 180]),
        ] {
            let from = now - length;
            let borders = borders.iter().map(|days| Some(from + days * DAY));
            let starts = std::iter::once(Some(from)).chain(borders.clone());
            let ends = borders.chain([None]);
            let mut expected: Vec<_> = starts.zip(ends).collect();
            let parts = parts_of(Some(from), None, StreamPlaysOrder::Asc, now);
            assert_eq!(parts, expected);
            expected.reverse();
            let parts = parts_of(Some(from), None, StreamPlaysOrder::Desc, now);
            assert_eq!(parts, expected);
        }
    }
}
