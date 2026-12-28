//! CKAN client for harvesting datasets from CKAN-compatible open data portals.
//!
//! # Future Extensions
//!
//! The `PortalClient` trait (defined in `ceres_core::traits`) was introduced in PR #90,
//! abstracting over portal types. Remaining portal implementations tracked in #61:
//! - Socrata API (used by many US cities): <https://dev.socrata.com/>
//! - DCAT-AP harvester for EU portals: <https://joinup.ec.europa.eu/collection/semantic-interoperability-community-semic/solution/dcat-application-profile-data-portals-europe>

use std::collections::HashSet;
use std::time::Duration;

use ceres_core::HttpConfig;
use ceres_core::LocalizedField;
use ceres_core::error::AppError;
use ceres_core::models::NewDataset;
use chrono::{DateTime, Utc};
use futures::TryStreamExt;
use futures::stream::BoxStream;
use reqwest::{Client, StatusCode, Url};
use serde::Deserialize;
use serde_json::Value;
use tokio::time::sleep;

use crate::transport::{credential_redirect_policy, require_secure_key_transport};

/// Why a request failed, as the paging loop needs to know it.
#[derive(Debug)]
enum PageError {
    /// The portal refuses offsets this deep. Retrying cannot help.
    TooDeep,
    App(AppError),
}

impl From<AppError> for PageError {
    fn from(error: AppError) -> Self {
        Self::App(error)
    }
}

impl From<PageError> for AppError {
    fn from(error: PageError) -> Self {
        match error {
            PageError::TooDeep => Self::Generic("portal pagination limit exceeded".to_string()),
            PageError::App(error) => error,
        }
    }
}

/// Whether a 429 body reports a fixed paging limit instead of a rate limit.
/// opendata.swiss answers every offset from 10,000 on with 429 and
/// "Pagination limit exceeded to protect cluster memory".
fn is_pagination_limit(body: &str) -> bool {
    body.to_ascii_lowercase().contains("pagination limit")
}

/// Generic wrapper for CKAN API responses.
///
/// CKAN API reference: <https://docs.ckan.org/en/2.9/api/>
///
/// CKAN always returns responses with the structure:
/// ```json
/// {
///     "success": bool,
///     "result": T
/// }
/// ```
#[derive(Deserialize, Debug)]
struct CkanResponse<T> {
    success: bool,
    result: T,
}

/// Response structure for CKAN package_search API.
#[derive(Deserialize, Debug)]
struct PackageSearchResult {
    count: usize,
    results: Vec<CkanDataset>,
}

/// Data Transfer Object for CKAN dataset details.
///
/// This structure represents the core fields returned by the CKAN `package_show` API.
/// Additional fields returned by CKAN are captured in the `extras` map.
///
/// The `title` and `notes` fields use [`LocalizedField`] to support both plain
/// strings and multilingual objects (e.g., `{"en": "...", "de": "..."}`).
///
/// # Examples
///
/// ```
/// use ceres_client::ckan::CkanDataset;
///
/// // Plain string fields (most portals)
/// let json = r#"{
///     "id": "dataset-123",
///     "name": "my-dataset",
///     "title": "My Dataset",
///     "notes": "Description of the dataset",
///     "organization": {"name": "test-org"}
/// }"#;
///
/// let dataset: CkanDataset = serde_json::from_str(json).unwrap();
/// assert_eq!(dataset.id, "dataset-123");
/// assert_eq!(dataset.title.resolve("en"), "My Dataset");
/// assert!(dataset.extras.contains_key("organization"));
///
/// // Multilingual fields (e.g., Swiss portals)
/// let json = r#"{
///     "id": "dataset-456",
///     "name": "swiss-dataset",
///     "title": {"en": "English Title", "de": "Deutscher Titel"},
///     "notes": {"en": "English description", "de": "Deutsche Beschreibung"}
/// }"#;
///
/// let dataset: CkanDataset = serde_json::from_str(json).unwrap();
/// assert_eq!(dataset.title.resolve("de"), "Deutscher Titel");
/// assert_eq!(dataset.notes.as_ref().unwrap().resolve("en"), "English description");
/// ```
#[derive(Deserialize, Debug, Clone)]
pub struct CkanDataset {
    /// Unique identifier for the dataset
    pub id: String,
    /// URL-friendly name/slug of the dataset
    pub name: String,
    /// Human-readable title of the dataset (plain string or multilingual object)
    pub title: LocalizedField,
    /// Optional description/notes about the dataset (plain string or multilingual object)
    pub notes: Option<LocalizedField>,
    /// All other fields returned by CKAN (e.g., organization, tags, resources)
    #[serde(flatten)]
    pub extras: serde_json::Map<String, Value>,
}

/// Stable order for paging through a catalog.
const SORT_OLDEST_FIRST: &str = "metadata_modified asc";
/// Order that puts the most recently modified record first.
const SORT_NEWEST_FIRST: &str = "metadata_modified desc";

/// Reads `metadata_modified`, which CKAN writes in UTC without an offset.
fn modified_at(dataset: &CkanDataset) -> Option<DateTime<Utc>> {
    let raw = dataset.extras.get("metadata_modified")?.as_str()?;
    DateTime::parse_from_rfc3339(raw)
        .map(|value| value.to_utc())
        .or_else(|_| {
            raw.parse::<chrono::NaiveDateTime>()
                .map(|value| value.and_utc())
        })
        .ok()
}

/// Filter for records modified at or after `since`, to the second.
fn modified_since_filter(since: DateTime<Utc>) -> String {
    format!(
        "metadata_modified:[{} TO *]",
        since.format("%Y-%m-%dT%H:%M:%SZ")
    )
}

/// The newest second read so far, and the records in it.
///
/// A portal can refuse to page past a fixed offset. Pages arrive oldest first,
/// so the listing can then go on with a date filter from this second at offset
/// zero. The filter is inclusive, and `ids` holds what it will return again.
#[derive(Default)]
struct Watermark {
    second: Option<i64>,
    ids: HashSet<String>,
}

impl Watermark {
    /// Drops the records already returned and moves the mark to the last one.
    fn advance(&mut self, page: &mut Vec<CkanDataset>) {
        page.retain(|dataset| !self.ids.contains(&dataset.id));
        for dataset in page {
            let Some(second) = modified_at(dataset).map(|at| at.timestamp()) else {
                continue;
            };
            if self.second.is_none_or(|current| second > current) {
                self.second = Some(second);
                self.ids.clear();
            }
            if self.second == Some(second) {
                self.ids.insert(dataset.id.clone());
            }
        }
    }
}

/// HTTP client for interacting with CKAN open data portals.
///
/// CKAN (Comprehensive Knowledge Archive Network) is an open-source data management
/// system used by many government open data portals worldwide.
///
/// # Examples
///
/// ```no_run
/// use ceres_client::CkanClient;
///
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let client = CkanClient::new("https://dati.gov.it")?;
/// let dataset_ids = client.list_package_ids().await?;
/// println!("Found {} datasets", dataset_ids.len());
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct CkanClient {
    client: Client,
    /// Portal identity / landing-page base (e.g. `https://catalog.data.gov`).
    /// Used for `base_url()` and constructing dataset landing URLs.
    base_url: Url,
    /// Base URL under which the CKAN action endpoints live, ending in `.../action/`
    /// (e.g. `https://example.org/api/3/action/`). Usually derived from `base_url`,
    /// but can differ when the action API is hosted elsewhere (e.g. data.gov's API
    /// moved to `https://api.gsa.gov/technology/datagov/v3/action/`).
    action_base: Url,
    /// Optional API key appended to every action request (e.g. data.gov via api.gsa.gov).
    api_key: Option<String>,
}

impl CkanClient {
    /// Delay between paginated API requests to avoid rate limiting.
    const PAGE_DELAY: Duration = Duration::from_secs(1);

    /// Maximum backoff delay for rate-limited retries within `request_with_retry`.
    const MAX_RETRY_DELAY: Duration = Duration::from_secs(30);

    /// Honor an upstream retry hint without allowing one portal to park an
    /// entire scheduled batch beyond Ceres' bounded backoff contract.
    fn retry_after_delay(seconds: u64) -> Duration {
        Duration::from_secs(seconds).min(Self::MAX_RETRY_DELAY)
    }

    /// Cooldown when a page request is rate-limited after exhausting low-level retries.
    /// The pagination loop waits this long before retrying the same page.
    const PAGE_RATE_LIMIT_COOLDOWN: Duration = Duration::from_secs(60);

    /// Maximum number of page-level retries when a page is rate-limited.
    const PAGE_RATE_LIMIT_RETRIES: u32 = 3;

    /// Minimum page size for adaptive reduction.
    /// Some portals truncate responses above ~1.5MB, so even 50 rows can fail
    /// if datasets at that offset are resource-heavy. 10 is low enough to
    /// handle any realistic dataset size while still making progress.
    const MIN_PAGE_SIZE: usize = 10;

    /// Default (and maximum) page size. Pagination starts here, drops on errors,
    /// and recovers back toward this after successful pages so a single transient
    /// truncation doesn't pin a large portal at a tiny page size for the rest of
    /// the harvest.
    const DEFAULT_PAGE_SIZE: usize = 1000;

    /// Hard ceiling for the adaptive per-request timeout.
    ///
    /// When a page times out the harvest both shrinks the page size *and* grows
    /// the per-request timeout (slow-but-healthy portals like govdata.de can take
    /// well over a minute to serve a single page). The growth is capped here so a
    /// genuinely dead portal still fails in bounded time.
    const MAX_PAGE_TIMEOUT: Duration = Duration::from_secs(300);

    /// Errors worth retrying with a smaller page size.
    ///
    /// Timeouts and body-related errors suggest the response is too large for
    /// the portal to serve reliably. Network errors during body streaming also
    /// qualify since a smaller page means less data to transfer.
    ///
    /// JSON decode errors (`error decoding response body`) are included because
    /// large/flaky portals — e.g. api.gsa.gov (data.gov) — intermittently return
    /// truncated or partial bodies on big pages; a smaller page usually succeeds.
    /// Reduction is bounded (down to `MIN_PAGE_SIZE`, then the page is abandoned),
    /// so a genuinely broken portal still fails in finite time rather than looping.
    fn is_page_size_reducible(err: &AppError) -> bool {
        match err {
            AppError::Timeout(_) | AppError::NetworkError(_) => true,
            // reqwest surfaces truncated/partial JSON as "error decoding response body".
            AppError::ClientError(msg) => msg.to_ascii_lowercase().contains("decod"),
            _ => false,
        }
    }

    /// Creates a new CKAN client for the specified portal.
    ///
    /// # Arguments
    ///
    /// * `base_url_str` - The base URL of the CKAN portal (e.g., <https://dati.gov.it>)
    ///
    /// # Returns
    ///
    /// Returns a configured `CkanClient` instance.
    ///
    /// # Errors
    ///
    /// Returns `AppError::Generic` if the URL is invalid or malformed.
    /// Returns `AppError::ClientError` if the HTTP client cannot be built.
    // TODO(validation): Add optional portal validation on construction
    // Could probe /api/3/action/site_read to verify it's a valid CKAN portal.
    // Add: pub async fn new_validated(url: &str) -> Result<Self, AppError>
    pub fn new(base_url_str: &str) -> Result<Self, AppError> {
        let base_url = Url::parse(base_url_str)
            .map_err(|_| AppError::InvalidPortalUrl(base_url_str.to_string()))?;
        let base_url = ensure_trailing_slash(base_url);

        let action_base = base_url
            .join("api/3/action/")
            .map_err(|e| AppError::Generic(e.to_string()))?;
        Self::build(base_url, action_base, None)
    }

    /// Creates a CKAN client whose action API lives at a different base URL and
    /// requires an API key, while still presenting `landing_base` as the portal
    /// identity (source portal / landing URLs).
    ///
    /// This is how US data.gov is harvested: its CKAN action API relocated to
    /// `https://api.gsa.gov/technology/datagov/v3/action/` and now requires an
    /// `api_key`, but datasets should still be attributed to `catalog.data.gov`.
    ///
    /// `action_base_str` must end in `/` so action names join correctly.
    pub fn new_with_api_base(
        landing_base_str: &str,
        action_base_str: &str,
        api_key: Option<String>,
    ) -> Result<Self, AppError> {
        let base_url = Url::parse(landing_base_str)
            .map_err(|_| AppError::InvalidPortalUrl(landing_base_str.to_string()))?;
        let base_url = ensure_trailing_slash(base_url);
        // `Url::join` drops the last path segment unless the base ends in '/', so
        // normalize a missing trailing slash rather than silently building the
        // wrong endpoint (e.g. ".../action" + "package_search" -> ".../package_search").
        let action_base_str = if action_base_str.ends_with('/') {
            action_base_str.to_string()
        } else {
            format!("{action_base_str}/")
        };
        let action_base = Url::parse(&action_base_str)
            .map_err(|_| AppError::InvalidPortalUrl(action_base_str.clone()))?;
        Self::build(base_url, action_base, api_key)
    }

    /// Shared constructor: builds the HTTP client and assembles the struct.
    fn build(base_url: Url, action_base: Url, api_key: Option<String>) -> Result<Self, AppError> {
        let mut builder = Client::builder()
            .user_agent(concat!(
                "Ceres/",
                env!("CARGO_PKG_VERSION"),
                " (+https://github.com/AndreaBozzo/Ceres)"
            ))
            // Client-level timeout is the hard ceiling; each request sets its own
            // (adaptive) timeout via `.timeout()`, which overrides this per-request.
            .timeout(Self::MAX_PAGE_TIMEOUT);
        if api_key.is_some() {
            require_secure_key_transport(&action_base, "api_key")?;
            builder = builder.redirect(credential_redirect_policy());
        }
        let client = builder
            .build()
            .map_err(|e| AppError::ClientError(e.to_string()))?;

        Ok(Self {
            client,
            base_url,
            action_base,
            api_key,
        })
    }

    /// Builds the URL for a CKAN action endpoint (e.g. `package_search`),
    /// appending the API key when configured.
    fn action_endpoint(&self, action: &str) -> Result<Url, AppError> {
        let mut url = self
            .action_base
            .join(action)
            .map_err(|e| AppError::Generic(e.to_string()))?;
        if let Some(key) = &self.api_key {
            url.query_pairs_mut().append_pair("api_key", key);
        }
        Ok(url)
    }

    /// Returns `url` as a string with any `api_key` query value redacted, so the
    /// data.gov API key never leaks into error messages, logs, or telemetry.
    fn redacted_url(url: &Url) -> String {
        if !url.query_pairs().any(|(k, _)| k == "api_key") {
            return url.to_string();
        }
        let mut out = url.clone();
        out.set_query(None);
        {
            let mut qp = out.query_pairs_mut();
            for (k, v) in url.query_pairs() {
                if k == "api_key" {
                    qp.append_pair("api_key", "REDACTED");
                } else {
                    qp.append_pair(k.as_ref(), v.as_ref());
                }
            }
        }
        out.to_string()
    }

    /// Removes the configured API key from an arbitrary error string. reqwest's
    /// error `Display` can embed the request URL (including `?api_key=...`), so
    /// any error text derived from it must be scrubbed before logging.
    fn scrub(&self, s: String) -> String {
        match &self.api_key {
            Some(key) if !key.is_empty() => s.replace(key.as_str(), "REDACTED"),
            _ => s,
        }
    }

    /// Fetches the complete list of dataset IDs from the CKAN portal.
    ///
    /// This method calls the CKAN `package_list` API endpoint, which returns
    /// all dataset identifiers available in the portal.
    ///
    /// # Returns
    ///
    /// A vector of dataset ID strings.
    ///
    /// # Errors
    ///
    /// Returns `AppError::ClientError` if the HTTP request fails.
    /// Returns `AppError::Generic` if the CKAN API returns an error.
    ///
    /// # Performance Note
    ///
    /// TODO(performance): Add pagination for large portals
    /// Large portals can have 100k+ datasets. CKAN supports limit/offset params.
    /// Consider: `list_package_ids_paginated(limit: usize, offset: usize)`
    /// Or streaming: `list_package_ids_stream() -> impl Stream<Item = ...>`
    pub async fn list_package_ids(&self) -> Result<Vec<String>, AppError> {
        let url = self.action_endpoint("package_list")?;

        let resp = self
            .request_with_retry(&url, HttpConfig::from_env().timeout)
            .await?;

        let ckan_resp: CkanResponse<Vec<String>> = resp
            .json()
            .await
            .map_err(|e| AppError::ClientError(e.to_string()))?;

        if !ckan_resp.success {
            return Err(AppError::Generic(
                "CKAN API returned success: false".to_string(),
            ));
        }

        Ok(ckan_resp.result)
    }

    /// Fetches the full details of a specific dataset by ID.
    ///
    /// This method calls the CKAN `package_show` API endpoint to retrieve
    /// complete metadata for a single dataset.
    ///
    /// # Arguments
    ///
    /// * `id` - The unique identifier or name slug of the dataset
    ///
    /// # Returns
    ///
    /// A `CkanDataset` containing the dataset's metadata.
    pub async fn show_package(&self, id: &str) -> Result<CkanDataset, AppError> {
        let mut url = self.action_endpoint("package_show")?;

        url.query_pairs_mut().append_pair("id", id);

        let resp = self
            .request_with_retry(&url, HttpConfig::from_env().timeout)
            .await?;

        let ckan_resp: CkanResponse<CkanDataset> = resp
            .json()
            .await
            .map_err(|e| AppError::ClientError(e.to_string()))?;

        if !ckan_resp.success {
            return Err(AppError::Generic(format!(
                "CKAN failed to show package {}",
                id
            )));
        }

        Ok(ckan_resp.result)
    }

    /// Searches for datasets modified since a given timestamp.
    ///
    /// Uses CKAN's `package_search` API with a `metadata_modified` filter to fetch
    /// only datasets that have been updated since the last sync. This enables
    /// incremental harvesting with ~99% fewer API calls in steady state.
    ///
    /// # Arguments
    ///
    /// * `since` - Only return datasets modified after this timestamp
    ///
    /// # Returns
    ///
    /// A vector of `CkanDataset` containing all datasets modified since the given time.
    /// Unlike `list_package_ids()` + `show_package()`, this returns complete dataset
    /// objects in a single paginated query.
    ///
    /// # Errors
    ///
    /// Returns `AppError::ClientError` if the HTTP request fails.
    /// Returns `AppError::Generic` if the CKAN API returns an error or doesn't support
    /// the `package_search` endpoint (some older CKAN instances).
    pub async fn search_modified_since(
        &self,
        since: DateTime<Utc>,
    ) -> Result<Vec<CkanDataset>, AppError> {
        let datasets = self
            .paginated_search(Some(modified_since_filter(since)))
            .await?;
        if datasets.is_empty() {
            self.verify_nothing_modified_since(since).await?;
        }
        Ok(datasets)
    }

    /// Confirms an empty incremental result against the newest record.
    ///
    /// Some portals answer every `metadata_modified` filter with `count: 0`
    /// (opendata.aragon.es), which reads exactly like an up-to-date catalog.
    /// Errors when a newer record exists, so the caller falls back to a full
    /// sync. A portal that cannot answer the probe keeps its empty result.
    async fn verify_nothing_modified_since(&self, since: DateTime<Utc>) -> Result<(), AppError> {
        let mut page_delay = Self::PAGE_DELAY;
        let timeout = HttpConfig::from_env().timeout;
        let newest = match self
            .fetch_search_page(None, 0, 1, SORT_NEWEST_FIRST, &mut page_delay, timeout)
            .await
        {
            Ok((datasets, _)) => datasets.first().and_then(modified_at),
            Err(error) => {
                tracing::warn!(
                    portal = %self.base_url,
                    error = %AppError::from(error),
                    "Could not confirm that the portal has nothing newer"
                );
                return Ok(());
            }
        };

        match newest {
            Some(newest) if newest > since => Err(AppError::Generic(format!(
                "metadata_modified filter returned no datasets, but the newest record is from {newest} and the last sync from {since}"
            ))),
            _ => Ok(()),
        }
    }

    /// Fetches all datasets from the portal using paginated `package_search`.
    ///
    /// This makes ~N/1000 API calls instead of N individual `package_show` calls,
    /// which is critical for large portals like HDX (~40k datasets) that enforce
    /// strict rate limits.
    pub async fn search_all_datasets(&self) -> Result<Vec<CkanDataset>, AppError> {
        self.paginated_search(None).await
    }

    /// Collects every page of `paginated_search_stream`.
    async fn paginated_search(&self, fq: Option<String>) -> Result<Vec<CkanDataset>, AppError> {
        self.paginated_search_stream(fq).try_concat().await
    }

    /// Streams datasets page-by-page instead of accumulating into a single Vec.
    ///
    /// Each yielded item is one page of results (up to `page_size` datasets).
    /// Memory is bounded to a single page at a time on the consumer side.
    /// Failed pages are retried with a smaller page and a longer timeout, and
    /// rate limits are handled per request and per page (`fetch_search_page`).
    /// When the portal refuses to page deeper, the listing goes on from the
    /// newest record read (see [`Watermark`]).
    fn paginated_search_stream(
        &self,
        fq: Option<String>,
    ) -> BoxStream<'_, Result<Vec<CkanDataset>, AppError>> {
        struct PaginationState {
            start: usize,
            page_size: usize,
            page_delay: Duration,
            page_timeout: Duration,
            done: bool,
            fq: Option<String>,
            watermark: Watermark,
            /// Second the current date window starts at, once there is one.
            window: Option<i64>,
        }

        let initial = PaginationState {
            start: 0,
            page_size: Self::DEFAULT_PAGE_SIZE,
            page_delay: Self::PAGE_DELAY,
            page_timeout: HttpConfig::from_env().timeout,
            done: false,
            fq,
            watermark: Watermark::default(),
            window: None,
        };

        Box::pin(futures::stream::unfold(
            initial,
            move |mut state| async move {
                if state.done {
                    return None;
                }

                loop {
                    match self
                        .fetch_search_page(
                            state.fq.as_deref(),
                            state.start,
                            state.page_size,
                            SORT_OLDEST_FIRST,
                            &mut state.page_delay,
                            state.page_timeout,
                        )
                        .await
                    {
                        Ok((mut datasets, total_count)) => {
                            let page_count = datasets.len();

                            // The window starts at a record already read, so an
                            // empty one means the portal ignored the filter.
                            if state.window.is_some() && state.start == 0 && page_count == 0 {
                                state.done = true;
                                let error = AppError::Generic(
                                    "pagination limit reached, and the metadata_modified filter returned no datasets".to_string(),
                                );
                                return Some((Err(error), state));
                            }
                            state.watermark.advance(&mut datasets);

                            if state.start + page_count >= total_count
                                || page_count < state.page_size
                            {
                                state.done = true;
                            } else {
                                state.start += state.page_size;
                                // Recover page size toward the default after a good
                                // page, so a transient truncation doesn't pin a large
                                // portal at a tiny page size for the rest of the harvest.
                                if state.page_size < Self::DEFAULT_PAGE_SIZE {
                                    state.page_size =
                                        (state.page_size * 2).min(Self::DEFAULT_PAGE_SIZE);
                                }
                            }

                            // Sleep between pages (skipped for last page)
                            if !state.done {
                                sleep(state.page_delay).await;
                            }

                            return Some((Ok(datasets), state));
                        }
                        Err(PageError::TooDeep) => {
                            let Some(second) = state
                                .watermark
                                .second
                                .filter(|second| Some(*second) != state.window)
                            else {
                                state.done = true;
                                let error = AppError::Generic(format!(
                                    "portal refuses to page past offset {}, and the records read so far give no later date to continue from",
                                    state.start
                                ));
                                return Some((Err(error), state));
                            };
                            let since = DateTime::from_timestamp(second, 0).unwrap_or_default();
                            tracing::info!(
                                portal = %self.base_url,
                                offset = state.start,
                                %since,
                                "Portal pagination limit reached, continuing from the newest record read"
                            );
                            state.fq = Some(modified_since_filter(since));
                            state.window = Some(second);
                            state.start = 0;
                            sleep(state.page_delay).await;
                        }
                        Err(PageError::App(e))
                            if state.page_size > Self::MIN_PAGE_SIZE
                                && Self::is_page_size_reducible(&e) =>
                        {
                            state.page_size = (state.page_size / 4).max(Self::MIN_PAGE_SIZE);
                            state.page_timeout =
                                (state.page_timeout * 2).min(Self::MAX_PAGE_TIMEOUT);
                            tracing::warn!(
                                new_page_size = state.page_size,
                                new_timeout_secs = state.page_timeout.as_secs(),
                                offset = state.start,
                                error = %e,
                                "Page failed, reducing page size and growing timeout, retrying"
                            );
                            continue; // retry same offset with smaller page
                        }
                        Err(PageError::App(e)) if Self::is_page_size_reducible(&e) => {
                            state.done = true;
                            return Some((
                                Err(AppError::Generic(format!(
                                    "package_search unreliable even at page_size={}: {e}",
                                    state.page_size
                                ))),
                                state,
                            ));
                        }
                        Err(PageError::App(e)) => {
                            state.done = true;
                            return Some((Err(e), state));
                        }
                    }
                }
            },
        ))
    }

    /// Returns the total dataset count from a lightweight `rows=0` query.
    pub async fn dataset_count(&self) -> Result<usize, AppError> {
        let mut page_delay = Self::PAGE_DELAY;
        let timeout = HttpConfig::from_env().timeout;
        let (_, total) = self
            .fetch_search_page(None, 0, 0, SORT_OLDEST_FIRST, &mut page_delay, timeout)
            .await?;
        Ok(total)
    }

    /// Fetches a single page of search results with rate-limit resilience.
    ///
    /// Returns `(datasets, total_count)` where `total_count` is the total number
    /// of matching datasets reported by CKAN (for pagination control).
    ///
    /// `request_timeout` is the per-request timeout; callers grow it adaptively
    /// alongside shrinking the page size when a portal is slow.
    async fn fetch_search_page(
        &self,
        fq: Option<&str>,
        start: usize,
        page_size: usize,
        sort: &str,
        page_delay: &mut Duration,
        request_timeout: Duration,
    ) -> Result<(Vec<CkanDataset>, usize), PageError> {
        let mut url = self.action_endpoint("package_search")?;

        {
            let mut pairs = url.query_pairs_mut();
            if let Some(filter) = fq {
                pairs.append_pair("fq", filter);
            }
            pairs
                .append_pair("rows", &page_size.to_string())
                .append_pair("start", &start.to_string())
                .append_pair("sort", sort);
        }

        // Page-level retry: if the request is rate-limited after exhausting
        // low-level retries, wait a longer cooldown and try the page again.
        let mut page_result = None;
        for page_attempt in 0..=Self::PAGE_RATE_LIMIT_RETRIES {
            match self.request_with_retry(&url, request_timeout).await {
                Ok(resp) => {
                    page_result = Some(Ok(resp));
                    break;
                }
                Err(PageError::App(AppError::RateLimitExceeded))
                    if page_attempt < Self::PAGE_RATE_LIMIT_RETRIES =>
                {
                    let cooldown = Self::PAGE_RATE_LIMIT_COOLDOWN * (page_attempt + 1);
                    sleep(cooldown).await;
                    *page_delay = (*page_delay * 2).min(Duration::from_secs(5));
                }
                Err(e) => {
                    page_result = Some(Err(e));
                    break;
                }
            }
        }

        let resp = match page_result {
            Some(Ok(resp)) => resp,
            Some(Err(e)) => return Err(e),
            None => return Err(AppError::RateLimitExceeded.into()),
        };

        let ckan_resp: CkanResponse<PackageSearchResult> = resp
            .json()
            .await
            .map_err(|e| AppError::ClientError(e.to_string()))?;

        if !ckan_resp.success {
            return Err(AppError::Generic(
                "CKAN package_search returned success: false".to_string(),
            )
            .into());
        }

        Ok((ckan_resp.result.results, ckan_resp.result.count))
    }

    /// Maximum retries for rate-limited (429) responses.
    /// Higher than normal retries because rate limits are transient.
    /// With 500ms base and 30s cap: 1s, 2s, 4s, 8s, 16s, 30s, 30s, 30s, 30s = ~151s total wait.
    const RATE_LIMIT_MAX_RETRIES: u32 = 10;

    // TODO(observability): Add detailed retry logging
    // Should log: (1) Attempt number and delay, (2) Reason for retry,
    // (3) Final error if all retries exhausted. Use tracing crate.
    async fn request_with_retry(
        &self,
        url: &Url,
        request_timeout: Duration,
    ) -> Result<reqwest::Response, PageError> {
        let http_config = HttpConfig::from_env();
        let max_retries = http_config.max_retries;
        let base_delay = http_config.retry_base_delay;
        let mut last_error = AppError::Generic("No attempts made".to_string());
        // Use higher retry count for 429s since they are transient
        let effective_max = Self::RATE_LIMIT_MAX_RETRIES.max(max_retries);

        for attempt in 1..=effective_max {
            match self
                .client
                .get(url.clone())
                .timeout(request_timeout)
                .send()
                .await
            {
                Ok(resp) => {
                    let status = resp.status();

                    if status.is_success() {
                        return Ok(resp);
                    }

                    if status == StatusCode::TOO_MANY_REQUESTS {
                        last_error = AppError::RateLimitExceeded;
                        let retry_after = resp
                            .headers()
                            .get("retry-after")
                            .and_then(|v| v.to_str().ok())
                            .and_then(|v| v.parse::<u64>().ok())
                            .map(Self::retry_after_delay);
                        if is_pagination_limit(&resp.text().await.unwrap_or_default()) {
                            return Err(PageError::TooDeep);
                        }
                        if attempt < effective_max {
                            // Respect Retry-After header if present, otherwise exponential backoff (capped)
                            let delay = retry_after.unwrap_or_else(|| {
                                (base_delay * 2_u32.pow(attempt)).min(Self::MAX_RETRY_DELAY)
                            });
                            sleep(delay).await;
                            continue;
                        }

                        return Err(last_error.into());
                    }

                    if status.is_server_error() {
                        last_error = AppError::ClientError(format!(
                            "Server error: HTTP {}",
                            status.as_u16()
                        ));
                        if attempt < max_retries {
                            let delay = base_delay * attempt;
                            sleep(delay).await;
                            continue;
                        }
                    }

                    return Err(AppError::ClientError(format!(
                        "HTTP {} from {}",
                        status.as_u16(),
                        Self::redacted_url(url)
                    ))
                    .into());
                }
                Err(e) => {
                    if e.is_timeout() {
                        last_error = AppError::Timeout(request_timeout.as_secs());
                    } else if e.is_connect() {
                        last_error =
                            AppError::NetworkError(self.scrub(format!("Connection failed: {}", e)));
                    } else {
                        last_error = AppError::ClientError(self.scrub(e.to_string()));
                    }

                    if attempt < max_retries && (e.is_timeout() || e.is_connect()) {
                        let delay = base_delay * attempt;
                        sleep(delay).await;
                        continue;
                    }
                }
            }
        }

        Err(last_error.into())
    }

    /// Converts a CKAN dataset into Ceres' internal `NewDataset` model.
    ///
    /// This helper method transforms CKAN-specific data structures into the format
    /// used by Ceres for database storage. Multilingual fields are resolved using
    /// the specified language preference.
    ///
    /// # Arguments
    ///
    /// * `dataset` - The CKAN dataset to convert
    /// * `portal_url` - The base URL of the CKAN portal
    /// * `url_template` - Optional URL template with `{id}` and `{name}` placeholders
    /// * `language` - Preferred language for resolving multilingual fields
    ///
    /// # Returns
    ///
    /// A `NewDataset` ready to be inserted into the database.
    ///
    /// # Examples
    ///
    /// ```
    /// use ceres_client::CkanClient;
    /// use ceres_client::ckan::CkanDataset;
    /// use ceres_core::LocalizedField;
    ///
    /// let ckan_dataset = CkanDataset {
    ///     id: "abc-123".to_string(),
    ///     name: "air-quality-data".to_string(),
    ///     title: LocalizedField::Plain("Air Quality Monitoring".to_string()),
    ///     notes: Some(LocalizedField::Plain("Data from air quality sensors".to_string())),
    ///     extras: serde_json::Map::new(),
    /// };
    ///
    /// let new_dataset = CkanClient::into_new_dataset(
    ///     ckan_dataset,
    ///     "https://dati.gov.it",
    ///     None,
    ///     "en",
    /// );
    ///
    /// assert_eq!(new_dataset.original_id, "abc-123");
    /// assert_eq!(new_dataset.url, "https://dati.gov.it/dataset/air-quality-data");
    /// assert_eq!(new_dataset.title, "Air Quality Monitoring");
    /// ```
    pub fn into_new_dataset(
        dataset: CkanDataset,
        portal_url: &str,
        url_template: Option<&str>,
        language: &str,
    ) -> NewDataset {
        let landing_page = match url_template {
            Some(template) => template
                .replace("{id}", &dataset.id)
                .replace("{name}", &dataset.name),
            None => format!(
                "{}/dataset/{}",
                portal_url.trim_end_matches('/'),
                dataset.name
            ),
        };

        let metadata_json = serde_json::Value::Object(dataset.extras.clone());

        // Resolve multilingual fields using preferred language
        let title = dataset.title.resolve(language);
        // Some portals (e.g., opendata.swiss) store the description in a
        // "description" field instead of "notes". Fall back to extras if needed.
        let description = dataset
            .notes
            .map(|n| n.resolve(language))
            .or_else(|| {
                dataset
                    .extras
                    .get("description")
                    .and_then(|v| serde_json::from_value::<LocalizedField>(v.clone()).ok())
                    .map(|f| f.resolve(language))
            })
            .filter(|d| !d.is_empty());

        // Content hash includes language for correct delta detection
        let content_hash = NewDataset::compute_content_hash_with_language(
            &title,
            description.as_deref(),
            language,
        );

        NewDataset {
            record_kind: ceres_core::CatalogRecordKind::Dataset,
            original_id: dataset.id,
            source_portal: portal_url.to_string(),
            url: landing_page,
            title,
            description,
            embedding: None,
            metadata: metadata_json,
            content_hash,
        }
    }
}

/// Adds a trailing slash to a URL path before it is used as a `Url::join` base.
/// Without it, `Url::join` treats the final path segment as a file and drops it
/// (for example, `/ckan` would incorrectly become `/api/3/action/`).
fn ensure_trailing_slash(mut url: Url) -> Url {
    if !url.path().ends_with('/') {
        url.set_path(&format!("{}/", url.path()));
    }
    url
}

// =============================================================================
// Trait Implementations: PortalClient and PortalClientFactory
// =============================================================================

impl ceres_core::traits::PortalClient for CkanClient {
    type PortalData = CkanDataset;

    fn portal_type(&self) -> &'static str {
        "ckan"
    }

    fn base_url(&self) -> &str {
        self.base_url.as_str()
    }

    async fn list_dataset_ids(&self) -> Result<Vec<String>, AppError> {
        self.list_package_ids().await
    }

    async fn get_dataset(&self, id: &str) -> Result<Self::PortalData, AppError> {
        self.show_package(id).await
    }

    fn into_new_dataset(
        data: Self::PortalData,
        portal_url: &str,
        url_template: Option<&str>,
        language: &str,
    ) -> NewDataset {
        CkanClient::into_new_dataset(data, portal_url, url_template, language)
    }

    async fn search_modified_since(
        &self,
        since: DateTime<Utc>,
    ) -> Result<Vec<Self::PortalData>, AppError> {
        self.search_modified_since(since).await
    }

    async fn search_all_datasets(&self) -> Result<Vec<Self::PortalData>, AppError> {
        self.search_all_datasets().await
    }

    fn search_all_datasets_stream(&self) -> BoxStream<'_, Result<Vec<Self::PortalData>, AppError>> {
        self.paginated_search_stream(None)
    }

    async fn dataset_count(&self) -> Result<usize, AppError> {
        self.dataset_count().await
    }

    fn count_matches_catalog(&self) -> bool {
        true
    }
}

/// Factory for creating CKAN portal clients.
#[derive(Debug, Clone, Default)]
pub struct CkanClientFactory;

impl CkanClientFactory {}

impl ceres_core::traits::PortalClientFactory for CkanClientFactory {
    type Client = CkanClient;

    fn create(
        &self,
        portal_url: &str,
        portal_type: ceres_core::config::PortalType,
        _language: &str,
        _profile: Option<ceres_core::config::DcatProfile>,
        _sparql_endpoint: Option<&str>,
        _ogc_endpoint: Option<&str>,
    ) -> Result<Self::Client, AppError> {
        match portal_type {
            ceres_core::config::PortalType::Ckan => CkanClient::new(portal_url),
            other => Err(AppError::ConfigError(format!(
                "CkanClientFactory can only create CKAN clients, but portal type {:?} was requested for URL {}",
                other, portal_url
            ))),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const PACKAGE_SEARCH_FIXTURE: &[u8] =
        include_bytes!("../tests/fixtures/ckan_package_search.json");

    #[test]
    fn test_new_with_valid_url() {
        let result = CkanClient::new("https://dati.gov.it");
        assert!(result.is_ok());
        let client = result.unwrap();
        assert_eq!(client.base_url.as_str(), "https://dati.gov.it/");
    }

    #[test]
    fn test_new_with_invalid_url() {
        let result = CkanClient::new("not-a-valid-url");
        assert!(result.is_err());

        if let Err(AppError::InvalidPortalUrl(url)) = result {
            assert_eq!(url, "not-a-valid-url");
        } else {
            panic!("Expected AppError::InvalidPortalUrl");
        }
    }

    #[test]
    fn test_default_action_endpoint() {
        let client = CkanClient::new("https://dati.gov.it").unwrap();
        let url = client.action_endpoint("package_list").unwrap();
        assert_eq!(
            url.as_str(),
            "https://dati.gov.it/api/3/action/package_list"
        );
        // No API key by default
        assert!(url.query().is_none());
    }

    #[test]
    fn test_default_action_endpoint_preserves_portal_path() {
        let client = CkanClient::new("https://opendata.aragon.es/ckan").unwrap();
        let url = client.action_endpoint("package_search").unwrap();
        assert_eq!(client.base_url.as_str(), "https://opendata.aragon.es/ckan/");
        assert_eq!(url.path(), "/ckan/api/3/action/package_search");
    }

    #[test]
    fn test_redacted_url_hides_api_key() {
        let url = Url::parse(
            "https://api.gsa.gov/technology/datagov/v3/action/package_search?rows=1000&api_key=SECRET123&start=0",
        )
        .unwrap();
        let red = CkanClient::redacted_url(&url);
        assert!(!red.contains("SECRET123"), "api key leaked: {red}");
        assert!(red.contains("api_key=REDACTED"));
        assert!(red.contains("rows=1000") && red.contains("start=0"));
        // A URL with no api_key is returned unchanged.
        let plain = Url::parse("https://dati.gov.it/api/3/action/package_search?rows=10").unwrap();
        assert_eq!(CkanClient::redacted_url(&plain), plain.to_string());
    }

    #[test]
    fn test_scrub_removes_api_key_from_error_text() {
        let client = CkanClient::new_with_api_base(
            "https://catalog.data.gov",
            "https://api.gsa.gov/technology/datagov/v3/action/",
            Some("TOPSECRET".to_string()),
        )
        .unwrap();
        let msg = client.scrub(
            "error sending request for url (https://api.gsa.gov/...?api_key=TOPSECRET): timed out"
                .to_string(),
        );
        assert!(!msg.contains("TOPSECRET"), "scrub failed: {msg}");
        assert!(msg.contains("REDACTED"));
    }

    #[test]
    fn test_new_with_api_base_refuses_key_over_cleartext() {
        let Err(err) = CkanClient::new_with_api_base(
            "https://catalog.data.gov",
            "http://api.example.org/action/",
            Some("SECRET".to_string()),
        ) else {
            panic!("an http action base must not receive the API key");
        };
        assert!(err.to_string().contains("not https"), "{err}");
        assert!(!err.to_string().contains("SECRET"), "{err}");
    }

    #[tokio::test]
    async fn test_api_key_redirect_to_cleartext_host_is_refused() {
        use wiremock::matchers::{method, path};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/3/action/package_list"))
            .respond_with(ResponseTemplate::new(302).insert_header(
                "location",
                "http://cleartext.invalid/api/3/action/package_list?api_key=SECRET",
            ))
            .mount(&server)
            .await;

        let action_base = format!("{}/api/3/action/", server.uri());
        let client =
            CkanClient::new_with_api_base(&server.uri(), &action_base, Some("SECRET".to_string()))
                .unwrap();
        let err = client.list_package_ids().await.unwrap_err().to_string();
        assert!(err.contains("error following redirect"), "{err}");
        assert!(!err.contains("SECRET"), "{err}");
    }

    /// Asks for changes since 2026-11-01 from a portal whose date filter
    /// matches nothing; `probe` answers the unfiltered newest-first request.
    async fn modified_since_with_empty_filter(
        probe: wiremock::ResponseTemplate,
    ) -> Result<Vec<CkanDataset>, AppError> {
        use wiremock::matchers::{method, path, query_param, query_param_is_missing};
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(method("GET"))
            .and(path("/api/3/action/package_search"))
            .and(query_param(
                "fq",
                "metadata_modified:[2026-11-01T00:00:00Z TO *]",
            ))
            .respond_with(ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "success": true, "result": {"count": 0, "results": []}
            })))
            .mount(&server)
            .await;
        Mock::given(method("GET"))
            .and(path("/api/3/action/package_search"))
            .and(query_param_is_missing("fq"))
            .and(query_param("sort", "metadata_modified desc"))
            .respond_with(probe)
            .expect(1)
            .mount(&server)
            .await;

        let client = CkanClient::new_with_api_base(
            &server.uri(),
            &format!("{}/api/3/action/", server.uri()),
            None,
        )
        .unwrap();
        client
            .search_modified_since("2026-11-01T00:00:00Z".parse().unwrap())
            .await
    }

    fn newest_record(modified: &str) -> wiremock::ResponseTemplate {
        wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
            "success": true,
            "result": {"count": 1, "results": [
                {"id": "a", "name": "a", "title": "A", "metadata_modified": modified}
            ]}
        }))
    }

    #[tokio::test]
    async fn test_empty_increment_with_a_newer_record_is_an_error() {
        for modified in ["2026-11-30T02:00:18.258519", "2026-11-30T02:00:18+01:00"] {
            let error = modified_since_with_empty_filter(newest_record(modified))
                .await
                .unwrap_err();
            assert!(error.to_string().contains("2026-11-30"), "{error}");
        }
    }

    #[tokio::test]
    async fn test_empty_increment_is_kept_when_nothing_is_newer() {
        // data.gov's frozen mirror (#182): the filter works, nothing changed.
        let datasets = modified_since_with_empty_filter(newest_record("2026-04-16T00:00:00"))
            .await
            .unwrap();
        assert!(datasets.is_empty());
    }

    #[tokio::test]
    async fn test_empty_increment_is_kept_when_the_probe_fails() {
        let datasets = modified_since_with_empty_filter(wiremock::ResponseTemplate::new(400))
            .await
            .unwrap();
        assert!(datasets.is_empty());
    }

    #[test]
    fn test_new_with_api_base_normalizes_missing_trailing_slash() {
        // Action base WITHOUT trailing slash must still build correct endpoints.
        let client = CkanClient::new_with_api_base(
            "https://catalog.data.gov",
            "https://api.gsa.gov/technology/datagov/v3/action",
            None,
        )
        .unwrap();
        let url = client.action_endpoint("package_search").unwrap();
        assert_eq!(url.path(), "/technology/datagov/v3/action/package_search");
    }

    #[test]
    fn test_data_gov_action_endpoint_uses_api_base_and_key() {
        let client = CkanClient::new_with_api_base(
            "https://catalog.data.gov",
            "https://api.gsa.gov/technology/datagov/v3/action/",
            Some("SECRET".to_string()),
        )
        .unwrap();

        // Portal identity stays catalog.data.gov (for source_portal / landing URLs)
        assert_eq!(client.base_url.as_str(), "https://catalog.data.gov/");

        let url = client.action_endpoint("package_search").unwrap();
        assert_eq!(url.host_str(), Some("api.gsa.gov"));
        assert_eq!(url.path(), "/technology/datagov/v3/action/package_search");
        assert_eq!(url.query(), Some("api_key=SECRET"));
    }

    #[test]
    fn test_into_new_dataset_basic() {
        let ckan_dataset = CkanDataset {
            id: "dataset-123".to_string(),
            name: "my-dataset".to_string(),
            title: LocalizedField::Plain("My Dataset".to_string()),
            notes: Some(LocalizedField::Plain("This is a test dataset".to_string())),
            extras: serde_json::Map::new(),
        };

        let portal_url = "https://dati.gov.it";
        let new_dataset = CkanClient::into_new_dataset(ckan_dataset, portal_url, None, "en");

        assert_eq!(new_dataset.original_id, "dataset-123");
        assert_eq!(new_dataset.source_portal, "https://dati.gov.it");
        assert_eq!(new_dataset.url, "https://dati.gov.it/dataset/my-dataset");
        assert_eq!(new_dataset.title, "My Dataset");
        assert!(new_dataset.embedding.is_none());

        // Verify content hash is computed correctly (includes language)
        let expected_hash = NewDataset::compute_content_hash_with_language(
            "My Dataset",
            Some("This is a test dataset"),
            "en",
        );
        assert_eq!(new_dataset.content_hash, expected_hash);
        assert_eq!(new_dataset.content_hash.len(), 64);
    }

    #[test]
    fn test_into_new_dataset_with_url_template() {
        let ckan_dataset = CkanDataset {
            id: "52db43b1-4d6a-446c-a3fc-b2e470fe5a45".to_string(),
            name: "raccolta-differenziata".to_string(),
            title: LocalizedField::Plain("Raccolta Differenziata".to_string()),
            notes: Some(LocalizedField::Plain(
                "Percentuale raccolta differenziata".to_string(),
            )),
            extras: serde_json::Map::new(),
        };

        let portal_url = "https://dati.gov.it/opendata/";
        let template = "https://www.dati.gov.it/view-dataset/dataset?id={id}";
        let new_dataset =
            CkanClient::into_new_dataset(ckan_dataset, portal_url, Some(template), "en");

        assert_eq!(
            new_dataset.url,
            "https://www.dati.gov.it/view-dataset/dataset?id=52db43b1-4d6a-446c-a3fc-b2e470fe5a45"
        );
        assert_eq!(new_dataset.source_portal, "https://dati.gov.it/opendata/");
    }

    #[test]
    fn test_into_new_dataset_url_template_with_name() {
        let ckan_dataset = CkanDataset {
            id: "abc-123".to_string(),
            name: "air-quality-data".to_string(),
            title: LocalizedField::Plain("Air Quality".to_string()),
            notes: None,
            extras: serde_json::Map::new(),
        };

        let template = "https://example.com/datasets/{name}/view";
        let new_dataset =
            CkanClient::into_new_dataset(ckan_dataset, "https://example.com", Some(template), "en");

        assert_eq!(
            new_dataset.url,
            "https://example.com/datasets/air-quality-data/view"
        );
    }

    #[test]
    fn test_ckan_response_deserialization() {
        let json = r#"{
            "success": true,
            "result": ["dataset-1", "dataset-2", "dataset-3"]
        }"#;

        let response: CkanResponse<Vec<String>> = serde_json::from_str(json).unwrap();
        assert!(response.success);
        assert_eq!(response.result.len(), 3);
    }

    #[test]
    fn test_package_search_fixture_deserialization() {
        let response: CkanResponse<PackageSearchResult> =
            serde_json::from_slice(PACKAGE_SEARCH_FIXTURE).unwrap();

        assert!(response.success);
        assert_eq!(response.result.count, 2);
        assert_eq!(response.result.results.len(), 2);
        assert_eq!(
            response.result.results[0].title.resolve("en"),
            "Air quality measurements"
        );
        assert_eq!(
            response.result.results[1].title.resolve("it"),
            "Popolazione per comune"
        );
        assert!(response.result.results[0].extras.contains_key("resources"));
    }

    #[test]
    fn test_ckan_dataset_deserialization() {
        let json = r#"{
            "id": "test-id",
            "name": "test-name",
            "title": "Test Title",
            "notes": "Test notes",
            "organization": {
                "name": "test-org"
            }
        }"#;

        let dataset: CkanDataset = serde_json::from_str(json).unwrap();
        assert_eq!(dataset.id, "test-id");
        assert_eq!(dataset.name, "test-name");
        assert_eq!(dataset.title.resolve("en"), "Test Title");
        assert!(dataset.extras.contains_key("organization"));
    }

    #[test]
    fn test_ckan_dataset_multilingual_deserialization() {
        let json = r#"{
            "id": "swiss-123",
            "name": "swiss-dataset",
            "title": {"en": "English Title", "de": "Deutscher Titel", "fr": "Titre Francais"},
            "notes": {"en": "English description", "de": "Deutsche Beschreibung"}
        }"#;

        let dataset: CkanDataset = serde_json::from_str(json).unwrap();
        assert_eq!(dataset.id, "swiss-123");
        assert_eq!(dataset.title.resolve("en"), "English Title");
        assert_eq!(dataset.title.resolve("de"), "Deutscher Titel");
        assert_eq!(dataset.title.resolve("it"), "English Title"); // fallback to en
        assert_eq!(
            dataset.notes.as_ref().unwrap().resolve("de"),
            "Deutsche Beschreibung"
        );
    }

    #[test]
    fn test_into_new_dataset_multilingual() {
        let json = r#"{
            "id": "swiss-dataset",
            "name": "test-multilingual",
            "title": {"en": "English Title", "de": "Deutscher Titel"},
            "notes": {"en": "English description", "de": "Deutsche Beschreibung"}
        }"#;
        let dataset: CkanDataset = serde_json::from_str(json).unwrap();
        let new_ds =
            CkanClient::into_new_dataset(dataset, "https://ckan.opendata.swiss", None, "de");
        assert_eq!(new_ds.title, "Deutscher Titel");
        assert_eq!(
            new_ds.description,
            Some("Deutsche Beschreibung".to_string())
        );
    }

    #[test]
    fn test_into_new_dataset_description_fallback() {
        // Swiss portal stores description in "description" field, not "notes"
        let json = r#"{
            "id": "swiss-no-notes",
            "name": "dataset-without-notes",
            "title": {"en": "English Title", "de": "Deutscher Titel"},
            "description": {"en": "English desc", "de": "Deutsche Beschreibung"}
        }"#;
        let dataset: CkanDataset = serde_json::from_str(json).unwrap();
        assert!(dataset.notes.is_none());
        let new_ds =
            CkanClient::into_new_dataset(dataset, "https://ckan.opendata.swiss", None, "en");
        assert_eq!(new_ds.description, Some("English desc".to_string()));
    }

    #[test]
    fn test_into_new_dataset_description_fallback_empty() {
        // If "description" exists but all translations are empty, description should be None
        let json = r#"{
            "id": "swiss-empty-desc",
            "name": "dataset-empty-desc",
            "title": "Some Title",
            "description": {"en": "", "de": "", "fr": ""}
        }"#;
        let dataset: CkanDataset = serde_json::from_str(json).unwrap();
        let new_ds =
            CkanClient::into_new_dataset(dataset, "https://ckan.opendata.swiss", None, "en");
        assert_eq!(new_ds.description, None);
    }

    #[test]
    fn test_into_new_dataset_notes_takes_priority() {
        // When both "notes" and "description" exist, "notes" should win
        let json = r#"{
            "id": "both-fields",
            "name": "dataset-both",
            "title": "Title",
            "notes": "Notes description",
            "description": {"en": "Extras description"}
        }"#;
        let dataset: CkanDataset = serde_json::from_str(json).unwrap();
        let new_ds = CkanClient::into_new_dataset(dataset, "https://example.com", None, "en");
        assert_eq!(new_ds.description, Some("Notes description".to_string()));
    }

    #[test]
    fn test_is_page_size_reducible_timeout() {
        assert!(CkanClient::is_page_size_reducible(&AppError::Timeout(30)));
    }

    #[test]
    fn retry_after_delay_is_capped() {
        assert_eq!(CkanClient::retry_after_delay(10), Duration::from_secs(10));
        assert_eq!(
            CkanClient::retry_after_delay(3_600),
            CkanClient::MAX_RETRY_DELAY
        );
    }

    #[test]
    fn test_is_page_size_reducible_decode_error() {
        // Truncated/partial JSON bodies (e.g. api.gsa.gov on big pages) should be
        // retried at a smaller page size, not treated as fatal.
        let err = AppError::ClientError("error decoding response body".to_string());
        assert!(CkanClient::is_page_size_reducible(&err));
    }

    #[test]
    fn test_is_page_size_reducible_http_status_error_not_reducible() {
        // A real HTTP status error (e.g. 404) must NOT trigger page-size reduction.
        let err = AppError::ClientError("HTTP 404 from https://example.org".to_string());
        assert!(!CkanClient::is_page_size_reducible(&err));
    }

    #[test]
    fn test_is_page_size_reducible_network_error() {
        let err = AppError::NetworkError("connection reset".to_string());
        assert!(CkanClient::is_page_size_reducible(&err));
    }

    #[test]
    fn test_is_page_size_reducible_non_reducible() {
        assert!(!CkanClient::is_page_size_reducible(
            &AppError::RateLimitExceeded
        ));
        assert!(!CkanClient::is_page_size_reducible(&AppError::Generic(
            "something".to_string()
        )));
    }

    /// A portal with one record per entry of `seconds`, its modification time.
    /// It answers 429 from offset 1,000 on. `filter` says whether it honours the date filter.
    struct CappedPortal {
        seconds: Vec<i64>,
        filter: bool,
    }

    impl wiremock::Respond for CappedPortal {
        fn respond(&self, request: &wiremock::Request) -> wiremock::ResponseTemplate {
            let query: std::collections::HashMap<_, _> =
                request.url.query_pairs().into_owned().collect();
            let start: usize = query["start"].parse().unwrap();
            let rows: usize = query["rows"].parse().unwrap();
            if start >= 1_000 {
                return wiremock::ResponseTemplate::new(429)
                    .insert_header("retry-after", "0")
                    .set_body_string("Pagination limit exceeded to protect cluster memory");
            }
            let since = query.get("fq").map(|fq| {
                let from = fq.strip_prefix("metadata_modified:[").unwrap();
                from.strip_suffix(" TO *]")
                    .unwrap()
                    .parse::<DateTime<Utc>>()
                    .unwrap()
                    .timestamp()
            });
            let matching: Vec<_> = self
                .seconds
                .iter()
                .enumerate()
                .filter(|(_, second)| since.is_none_or(|since| self.filter && **second >= since))
                .collect();
            let results: Vec<_> = matching
                .iter()
                .skip(start)
                .take(rows)
                .map(|(id, second)| {
                    let at = DateTime::from_timestamp(**second, 250_000_000).unwrap();
                    serde_json::json!({
                        "id": id.to_string(), "name": id.to_string(), "title": "T",
                        "metadata_modified": at.format("%Y-%m-%dT%H:%M:%S%.6f").to_string(),
                    })
                })
                .collect();
            wiremock::ResponseTemplate::new(200).set_body_json(serde_json::json!({
                "success": true, "result": {"count": matching.len(), "results": results}
            }))
        }
    }

    async fn capped_portal(
        seconds: Vec<i64>,
        filter: bool,
        since: Option<i64>,
    ) -> (Result<Vec<usize>, AppError>, usize) {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::any())
            .respond_with(CappedPortal { seconds, filter })
            .mount(&server)
            .await;
        let client = CkanClient::new(&server.uri()).unwrap();
        let datasets = match since {
            Some(since) => {
                let since = DateTime::from_timestamp(since, 0).unwrap();
                client.search_modified_since(since).await
            }
            None => client.search_all_datasets().await,
        };
        let ids = datasets.map(|all| all.iter().map(|d| d.id.parse().unwrap()).collect());
        (ids, server.received_requests().await.unwrap().len())
    }

    #[tokio::test]
    async fn test_listing_goes_on_past_a_pagination_limit() {
        // Records 990 to 1009 share a second, so the limit cuts through them.
        let seconds: Vec<i64> = (0..1_500)
            .map(|i| if (990..1_010).contains(&i) { 990 } else { i })
            .collect();

        let (ids, requests) = capped_portal(seconds.clone(), true, None).await;
        assert_eq!(ids.unwrap(), (0..1_500).collect::<Vec<_>>());
        assert_eq!(requests, 3, "page, refusal, rest");

        // The same for an incremental sync, which starts with a filter.
        let (ids, _) = capped_portal(seconds, true, Some(100)).await;
        assert_eq!(ids.unwrap(), (100..1_500).collect::<Vec<_>>());
    }

    #[tokio::test]
    async fn test_an_unreachable_rest_of_the_catalog_is_an_error() {
        // The portal drops the date filter.
        let (ids, _) = capped_portal((0..1_500).collect(), false, None).await;
        assert!(
            ids.unwrap_err()
                .to_string()
                .contains("returned no datasets")
        );

        // More records in one second than the portal lets through.
        let (ids, requests) = capped_portal(vec![7; 1_500], true, None).await;
        assert!(ids.unwrap_err().to_string().contains("no later date"));
        assert_eq!(requests, 4);
    }

    #[tokio::test]
    async fn test_an_ordinary_rate_limit_is_still_retried() {
        let server = wiremock::MockServer::start().await;
        wiremock::Mock::given(wiremock::matchers::any())
            .respond_with(
                wiremock::ResponseTemplate::new(429)
                    .insert_header("retry-after", "0")
                    .set_body_string("Too many requests"),
            )
            .up_to_n_times(1)
            .mount(&server)
            .await;
        wiremock::Mock::given(wiremock::matchers::any())
            .respond_with(newest_record("2026-11-30T02:00:18"))
            .mount(&server)
            .await;
        let client = CkanClient::new(&server.uri()).unwrap();
        assert_eq!(client.search_all_datasets().await.unwrap().len(), 1);
    }

    // ---- Integration smoke test (requires network) -------------------------

    #[tokio::test]
    #[ignore = "requires network access to a public CKAN portal"]
    async fn ckan_smoke_catalog() {
        // Opt-in smoke test:
        //   cargo test -p ceres-client ckan::tests::ckan_smoke_catalog -- --ignored --exact
        // Override the portal with CERES_CKAN_SMOKE_URL (defaults to a small,
        // reliable municipal catalog).
        let url = std::env::var("CERES_CKAN_SMOKE_URL")
            .unwrap_or_else(|_| "https://ckan.a2gov.org".to_string());
        let client = CkanClient::new(&url).unwrap();
        let count = client.dataset_count().await.unwrap();
        assert!(count > 0, "{url} returned no datasets");
        let datasets = client.search_all_datasets().await.unwrap();
        assert!(!datasets.is_empty(), "{url} returned no usable datasets");
        let first = &datasets[0];
        assert!(!first.id.is_empty(), "first dataset id is empty");
        assert!(!first.name.is_empty(), "first dataset name is empty");
        let distinct: HashSet<_> = datasets.iter().map(|d| &d.id).collect();
        eprintln!(
            "{url}: {count} datasets on the portal, {} read, {} distinct; first={}",
            datasets.len(),
            distinct.len(),
            first.name
        );
    }
}
