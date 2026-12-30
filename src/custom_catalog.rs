//! Custom-catalog endpoints. **NOT for music recognition** — see [`CustomCatalog::add`].

use std::time::Duration;

use reqwest::multipart::Form;
use serde_json::Value;

use crate::client::{decode_or_raise, request, AudDInner};
use crate::errors::AudDError;
use crate::models::{lenient_list, CatalogSong};
use crate::retry::{RetryClass, RetryPolicy};
use crate::source::{prepare_source, Source};

/// The API can take a minute to answer. For an upload, the time also includes
/// sending the file.
const ANSWER_TIMEOUT: Duration = Duration::from_secs(90);
const UPLOAD_TIMEOUT: Duration = Duration::from_secs(300);

/// `custom_catalog.*` namespace. Reach via [`crate::AudD::custom_catalog`].
pub struct CustomCatalog<'a> {
    inner: &'a AudDInner,
}

impl<'a> CustomCatalog<'a> {
    pub(crate) fn new(inner: &'a AudDInner) -> Self {
        Self { inner }
    }

    /// **This is NOT how you submit audio for music recognition.**
    ///
    /// For music recognition, use [`crate::AudD::recognize`] (or
    /// [`crate::AudD::recognize_enterprise`] to scan beyond the first 12
    /// seconds of a file).
    /// This method adds a song to your **private fingerprint catalog** so
    /// AudD's recognition can later identify *your own* tracks for *your
    /// account only*. Requires special access — contact api@audd.io if you
    /// need it enabled. With this access, `recognize` searches your catalog
    /// instead of our music database.
    ///
    /// Calling this again with the same `audio_id` replaces the song. Track
    /// `audio_id` ↔ song mappings on your side: [`Self::list`] returns the IDs
    /// that are in the catalog, and [`Self::delete`] removes a song.
    ///
    /// The formats and the limits: <https://docs.audd.io/upload_audio_endpoint>
    ///
    /// # Retry policy
    ///
    /// The upload is sent once and never retried automatically, whatever the
    /// client's `max_attempts` setting: any error (transport, 5xx, etc.)
    /// surfaces immediately. Check the error before sending it again (an
    /// upload to an `audio_id` that already holds a song replaces it).
    ///
    /// # Errors
    ///
    /// Returns [`AudDError`] for transport, server, or parse failures. Codes
    /// 904 and 905 from these endpoints are mapped to
    /// [`crate::ErrorKind::CustomCatalogAccess`] with an override message
    /// explaining the special-access requirement.
    pub async fn add(&self, audio_id: i64, source: impl Into<Source>) -> Result<(), AudDError> {
        let reopen = prepare_source(source.into())?;
        let url = format!("{}/upload/", self.inner.api_base);
        let fields = [("audio_id", audio_id.to_string())];
        // Sent once and never retried automatically, whatever the client's
        // `max_attempts` setting.
        let policy = RetryPolicy::new(RetryClass::Mutating).with_max_attempts(1);
        let resp = request(self.inner, "upload", &url, policy, || async {
            let form = reopen().await?.apply(Form::new())?;
            let http = &self.inner.http;
            http.post_form(&url, &fields, Some(form), Some(UPLOAD_TIMEOUT))
                .await
        })
        .await?;
        decode_or_raise(resp, /* custom_catalog_context = */ true)?;
        Ok(())
    }

    /// All the songs in your catalog, sorted by their `audio_id`. A song that's
    /// still being added isn't in the list yet.
    ///
    /// ```no_run
    /// # async fn run(audd: audd::AudD) -> Result<(), audd::AudDError> {
    /// for song in audd.custom_catalog().list().await? {
    ///     println!("{:?}: {:?} ms", song.audio_id, song.duration_ms);
    /// }
    /// # Ok(()) }
    /// ```
    ///
    /// # Errors
    ///
    /// Same as [`Self::add`].
    pub async fn list(&self) -> Result<Vec<CatalogSong>, AudDError> {
        let mut body = self.post("list", &[], self.inner.read_policy()).await?;
        let songs = body.get_mut("result").map(Value::take);
        Ok(lenient_list(songs.unwrap_or_default()))
    }

    /// Remove a song from your catalog. It isn't recognized anymore after that.
    /// If there's no song with this `audio_id`, that isn't an error.
    ///
    /// # Errors
    ///
    /// Same as [`Self::add`].
    pub async fn delete(&self, audio_id: i64) -> Result<(), AudDError> {
        let fields = [("audio_id", audio_id.to_string())];
        self.post("delete", &fields, self.inner.mutating_policy())
            .await
            .map(drop)
    }

    async fn post(
        &self,
        method: &str,
        fields: &[(&str, String)],
        policy: RetryPolicy,
    ) -> Result<Value, AudDError> {
        let url = format!("{}/{method}/", self.inner.api_base);
        let resp = request(self.inner, method, &url, policy, || {
            let http = &self.inner.http;
            http.post_form(&url, fields, None, Some(ANSWER_TIMEOUT))
        })
        .await?;
        decode_or_raise(resp, /* custom_catalog_context = */ true)
    }
}
