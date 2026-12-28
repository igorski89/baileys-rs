use super::{
    DownloadPlan, EncryptedFile, Error, Keys, MediaType, Range, decrypt_download, upload_url,
};
use crate::{
    binary::{BinaryNode, NodeContent},
    defaults,
};
use futures_util::{StreamExt, future::BoxFuture};
use reqwest::header::{
    AUTHORIZATION, CONTENT_LENGTH, CONTENT_TYPE, COOKIE, HeaderMap, LOCATION, ORIGIN,
    PROXY_AUTHORIZATION, RANGE,
};
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};
use tokio::{io::AsyncWrite, time::Instant};
use tokio_util::io::{ReaderStream, StreamReader, SyncIoBridge};

#[derive(Debug, Clone, PartialEq)]
pub struct UploadHost {
    pub hostname: String,
    pub max_content_length_bytes: f64,
}
#[derive(Clone, PartialEq)]
pub struct MediaConnection {
    pub hosts: Vec<UploadHost>,
    pub auth: String,
    pub ttl_seconds: f64,
    pub fetched_at: SystemTime,
}
impl std::fmt::Debug for MediaConnection {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MediaConnection")
            .field("hosts", &self.hosts)
            .field("ttl_seconds", &self.ttl_seconds)
            .finish_non_exhaustive()
    }
}
impl MediaConnection {
    /// The source expires only when elapsed time is strictly greater than TTL.
    pub fn expired_at(&self, now: SystemTime) -> bool {
        let millis = |time: SystemTime| match time.duration_since(SystemTime::UNIX_EPOCH) {
            Ok(d) => d.as_millis() as f64,
            Err(e) => -(e.duration().as_millis() as f64),
        };
        let elapsed = (millis(now) - millis(self.fetched_at)) / 1000.0;
        elapsed > self.ttl_seconds
    }
    pub fn parse(response: &BinaryNode, fetched_at: SystemTime) -> Result<Self, Error> {
        let node = response
            .child("media_conn")
            .ok_or(Error::Node("missing media_conn"))?;
        let number = |s: Option<&String>| s.map(|s| crate::privacy::number(s)).unwrap_or(f64::NAN);
        Ok(Self {
            hosts: node
                .children("host")
                .map(|h| {
                    Ok(UploadHost {
                        hostname: h
                            .attrs
                            .get("hostname")
                            .cloned()
                            .ok_or(Error::Node("missing media hostname"))?,
                        max_content_length_bytes: number(h.attrs.get("maxContentLengthBytes")),
                    })
                })
                .collect::<Result<_, Error>>()?,
            auth: node
                .attrs
                .get("auth")
                .cloned()
                .ok_or(Error::Node("missing media auth"))?,
            ttl_seconds: number(node.attrs.get("ttl")),
            fetched_at,
        })
    }
    pub fn query() -> BinaryNode {
        BinaryNode::new("iq")
            .attr("type", "set")
            .attr("xmlns", "w:m")
            .attr("to", "@s.whatsapp.net")
            .with_content(NodeContent::Children(vec![BinaryNode::new("media_conn")]))
    }
}
/// Node's fetch gives up after 300 seconds without headers, or between body chunks.
/// Without this, a silent server would hold app-state sync, and its lock, forever.
const READ_TIMEOUT: Duration = Duration::from_secs(300);
/// Upstream 7.2.0 (#3024): without it a host that went silent kept a send pending
/// forever, and the next host was never tried.
const UPLOAD_IDLE_TIMEOUT: Duration = Duration::from_secs(60);
const MAX_MEDIA_REDIRECTS: usize = 5;
/// Upstream 7.0.2: a media redirect stays on https, without credentials, on the
/// same host or on another WhatsApp media host (without a port).
fn allowed_media_redirect(first: &url::Url, next: &url::Url) -> bool {
    let host = |url: &url::Url| match url.port() {
        Some(port) => format!("{}:{port}", url.host_str().unwrap_or("")),
        None => url.host_str().unwrap_or("").to_owned(),
    };
    next.scheme() == "https"
        && next.username().is_empty()
        && next.password().is_none()
        && (host(next) == host(first)
            || (next.port().is_none()
                && super::is_whatsapp_media_host(next.host_str().unwrap_or(""))))
}
#[derive(Debug, Clone, Default, PartialEq, serde::Deserialize)]
pub struct UploadResponse {
    pub url: Option<String>,
    pub direct_path: Option<String>,
    pub meta_hmac: Option<String>,
    pub ts: Option<f64>,
    pub fbid: Option<f64>,
    /// A channel upload's handle, which the publish stanza names as
    /// `media_id` (upstream 7.1.1).
    #[serde(default, deserialize_with = "nonempty_string")]
    pub handle: Option<String>,
    /// The thumbnail the server made for a channel image or video
    /// (upstream 7.2.1, #3069).
    #[serde(default)]
    pub thumbnail_info: Option<ThumbnailInfo>,
}
/// `thumbnail_info` of a channel upload's answer.
#[derive(Debug, Clone, Default, PartialEq, serde::Deserialize)]
pub struct ThumbnailInfo {
    pub thumbnail_direct_path: Option<String>,
    /// Base64.
    pub thumbnail_sha256: Option<String>,
}
/// Upstream keeps a handle only when it is a non-empty string.
fn nonempty_string<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<Option<String>, D::Error> {
    let value = <serde_json::Value as serde::Deserialize>::deserialize(deserializer)?;
    Ok(value.as_str().filter(|s| !s.is_empty()).map(str::to_owned))
}
#[derive(Debug, Clone, Default)]
pub struct UploadOptions {
    pub custom_hosts: Vec<UploadHost>,
    pub headers: HeaderMap,
    /// How long an upload may go without network activity before the next host
    /// is tried: 60 seconds by default, zero turns it off.
    pub timeout: Option<Duration>,
    /// Upload to a channel (upstream 7.1.1, with 7.2.1's server thumbnails):
    /// the `/newsletter/newsletter-<type>` paths (documents keep
    /// `/mms/document`), `server_thumb_gen=1` for images and videos, and the
    /// raw file rather than an encrypted one. Set by the socket for channel
    /// sends with `Config::channel_posts`.
    pub newsletter: bool,
}
#[derive(Debug, Clone)]
pub struct UploadRequest {
    pub url: String,
    pub path: PathBuf,
    pub headers: HeaderMap,
    /// See `UploadOptions::timeout`.
    pub timeout: Option<Duration>,
}
pub trait UploadTransport: Send + Sync {
    fn upload<'a>(
        &'a self,
        request: UploadRequest,
    ) -> BoxFuture<'a, Result<Option<UploadResponse>, Error>>;
}
/// Original host order is retained after an unsuccessful JSON response refreshes auth.
/// Transport failures advance hosts without forcing a media-connection refresh;
/// invalid JSON is an absent response and triggers a refresh.
pub async fn upload_with<T, F, Fut>(
    transport: &T,
    path: &Path,
    kind: MediaType,
    hash: &str,
    options: &UploadOptions,
    mut refresh: F,
) -> Result<UploadResponse, Error>
where
    T: UploadTransport + ?Sized,
    F: FnMut(bool) -> Fut,
    Fut: std::future::Future<Output = Result<MediaConnection, Error>>,
{
    let mut connection = refresh(false).await?;
    let hosts: Vec<_> = options
        .custom_hosts
        .iter()
        .chain(&connection.hosts)
        .cloned()
        .collect();
    let mut headers = options.headers.clone();
    headers.insert(CONTENT_TYPE, "application/octet-stream".parse().unwrap());
    headers.insert(ORIGIN, defaults::DEFAULT_ORIGIN.parse().unwrap());
    for host in &hosts {
        let result = transport
            .upload(UploadRequest {
                url: if options.newsletter {
                    super::retry::newsletter_upload_url(
                        &host.hostname,
                        kind,
                        hash,
                        &connection.auth,
                    )
                } else {
                    upload_url(&host.hostname, kind, hash, &connection.auth)
                },
                path: path.to_owned(),
                headers: headers.clone(),
                timeout: options.timeout,
            })
            .await;
        match result {
            Ok(Some(result))
                if result.url.as_ref().is_some_and(|s| !s.is_empty())
                    || result.direct_path.as_ref().is_some_and(|s| !s.is_empty()) =>
            {
                return Ok(result);
            }
            Ok(result) => match refresh(true).await {
                Ok(updated) => {
                    connection = updated;
                    tracing::warn!(
                        upload_result = ?result,
                        "{}",
                        upload_error_message(&hosts, &connection, &host.hostname)
                    );
                }
                Err(error) => tracing::warn!(
                    ?error,
                    upload_result = ?result,
                    "{}",
                    upload_error_message(&hosts, &connection, &host.hostname)
                ),
            },
            Err(error) => tracing::warn!(
                ?error,
                "{}",
                upload_error_message(&hosts, &connection, &host.hostname)
            ),
        }
    }
    Err(Error::UploadFailed)
}

// Upstream indexes the combined host list with the server host count to tell the last host.
fn upload_error_message(
    hosts: &[UploadHost],
    connection: &MediaConnection,
    hostname: &str,
) -> String {
    let last = connection
        .hosts
        .len()
        .checked_sub(1)
        .and_then(|index| hosts.get(index))
        .is_some_and(|last| last.hostname == hostname);
    format!(
        "Error in uploading to {hostname} {}",
        if last { "" } else { ", retrying..." }
    )
}

/// Reusable native HTTP clients; the upload client must disable automatic redirects
/// so every redirect reopens and replays the file as a POST, including 301/302/303.
/// Media downloads use a client without automatic redirects too: each hop is checked
/// against upstream 7.0.2's rules (`download_response`).
#[derive(Debug, Clone)]
pub struct HttpClient {
    download: reqwest::Client,
    upload: reqwest::Client,
    media: reqwest::Client,
    /// Link previews (upstream 7.0.2): no automatic redirects, and our own
    /// clients resolve through `PublicOnlyResolver`.
    preview: reqwest::Client,
    preview_policy: std::sync::Arc<crate::link_preview::PreviewPolicy>,
    read_timeout: Option<Duration>,
}
impl HttpClient {
    pub fn new() -> Result<Self, Error> {
        Self::with_read_timeout(READ_TIMEOUT)
    }
    /// Give up on a download when the server sends nothing for this long.
    pub fn with_read_timeout(read_timeout: Duration) -> Result<Self, Error> {
        Ok(Self {
            // Node's fetch follows up to twenty redirects.
            download: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::limited(20))
                .read_timeout(read_timeout)
                .build()?,
            upload: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .build()?,
            media: reqwest::Client::builder()
                .redirect(reqwest::redirect::Policy::none())
                .read_timeout(read_timeout)
                .build()?,
            preview: crate::link_preview::preview_client(read_timeout, Default::default())?,
            preview_policy: Default::default(),
            read_timeout: Some(read_timeout),
        })
    }
    /// Replace the address check for link previews. Only for tests against
    /// local servers; previews must not reach non-public addresses.
    #[doc(hidden)]
    pub fn with_preview_address_check(
        self,
        check: fn(std::net::IpAddr) -> bool,
    ) -> Result<Self, Error> {
        let mut policy = (*self.preview_policy).clone();
        policy.check = check;
        self.with_preview_policy(policy)
    }
    /// Resolve a name to a fixed address for link previews. Only for tests.
    #[doc(hidden)]
    pub fn with_preview_host(self, name: &str, address: std::net::IpAddr) -> Result<Self, Error> {
        let mut policy = (*self.preview_policy).clone();
        policy.hosts.push((name.to_owned(), address));
        self.with_preview_policy(policy)
    }
    fn with_preview_policy(
        mut self,
        policy: crate::link_preview::PreviewPolicy,
    ) -> Result<Self, Error> {
        self.preview_policy = std::sync::Arc::new(policy);
        if let Some(read_timeout) = self.read_timeout {
            self.preview =
                crate::link_preview::preview_client(read_timeout, self.preview_policy.clone())?;
        }
        Ok(self)
    }
    pub(crate) fn preview(&self) -> (&reqwest::Client, &crate::link_preview::PreviewPolicy) {
        (&self.preview, &self.preview_policy)
    }
    /// Supply clients to configure proxy, TLS roots, DNS overrides and connection limits.
    /// Media downloads and link previews also use `upload_without_redirects`,
    /// which must not follow redirects itself, so each hop can be checked. Its
    /// DNS is the caller's, so a preview's addresses are checked before each
    /// request but not again at connect time, as upstream with a dispatcher.
    pub fn with_clients(
        download: reqwest::Client,
        upload_without_redirects: reqwest::Client,
    ) -> Self {
        Self {
            download,
            media: upload_without_redirects.clone(),
            preview: upload_without_redirects.clone(),
            preview_policy: Default::default(),
            read_timeout: None,
            upload: upload_without_redirects,
        }
    }
    pub async fn get(&self, url: &str, headers: HeaderMap) -> Result<reqwest::Response, Error> {
        let response = self.download.get(url).headers(headers).send().await?;
        if !response.status().is_success() {
            return Err(Error::HttpStatus(response.status().as_u16()));
        }
        Ok(response)
    }
    /// Decrypt into an owned async writer with bounded buffers on a blocking worker.
    /// A full download's MAC is checked, as upstream 7.0.2; the writer may hold
    /// unverified plaintext when this fails.
    pub async fn download_to<W>(
        &self,
        url: &str,
        keys: Keys,
        range: Range,
        headers: HeaderMap,
        output: W,
    ) -> Result<u64, Error>
    where
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let response = self.download_response(url, range, headers).await?;
        self.decrypt_response_to(response, keys, range, output)
            .await
    }
    pub async fn download_response(
        &self,
        url: &str,
        range: Range,
        mut headers: HeaderMap,
    ) -> Result<reqwest::Response, Error> {
        let plan = DownloadPlan::new(range)?;
        headers.insert(ORIGIN, defaults::DEFAULT_ORIGIN.parse().unwrap());
        if let Some(range) = plan.range_header() {
            headers.insert(RANGE, range.parse().unwrap());
        }
        let first = url::Url::parse(url).map_err(|_| Error::InvalidUrl("Invalid media URL"))?;
        let mut current = first.clone();
        for redirects in 0.. {
            let mut hop = headers.clone();
            if current.origin() != first.origin() {
                // credentials are for the original host only
                for name in [AUTHORIZATION, COOKIE, PROXY_AUTHORIZATION] {
                    hop.remove(name);
                }
            }
            let response = self.media.get(current.clone()).headers(hop).send().await?;
            let location = response
                .headers()
                .get(LOCATION)
                .and_then(|value| value.to_str().ok());
            // only fetch's redirect statuses; a 304 with a Location is not a redirect
            let (true, Some(location)) = (
                matches!(response.status().as_u16(), 301 | 302 | 303 | 307 | 308),
                location,
            ) else {
                if !response.status().is_success() {
                    return Err(Error::HttpStatus(response.status().as_u16()));
                }
                return Ok(response);
            };
            let next = current
                .join(location)
                .map_err(|_| Error::InvalidUrl("Media redirect is not allowed"))?;
            if redirects >= MAX_MEDIA_REDIRECTS || !allowed_media_redirect(&first, &next) {
                return Err(Error::InvalidUrl("Media redirect is not allowed"));
            }
            current = next;
        }
        unreachable!("the redirect loop returns")
    }
    pub async fn decrypt_response_to<W>(
        &self,
        response: reqwest::Response,
        keys: Keys,
        range: Range,
        output: W,
    ) -> Result<u64, Error>
    where
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let mut plan = DownloadPlan::new(range)?;
        // a Range header the caller set makes the download partial
        if response.status() == reqwest::StatusCode::PARTIAL_CONTENT {
            plan.verify_mac = false;
        }
        let input = StreamReader::new(
            response
                .bytes_stream()
                .map(|r| r.map_err(std::io::Error::other)),
        );
        let input = SyncIoBridge::new(input);
        let mut output = SyncIoBridge::new(output);
        tokio::task::spawn_blocking(move || {
            let mut buffered = std::io::BufWriter::with_capacity(64 * 1024, &mut output);
            let bytes = decrypt_download(input, &mut buffered, &keys, &plan)?;
            std::io::Write::flush(&mut buffered)?;
            Ok(bytes)
        })
        .await
        .map_err(|_| Error::Task)?
    }
    pub async fn download_message_to<W>(
        &self,
        message: &crate::proto::WebMessageInfo,
        options: &super::DownloadOptions,
        output: W,
    ) -> Result<u64, Error>
    where
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let media = super::download_content(message.message.as_ref())?;
        let url = super::download_url(
            media.direct_path.as_deref(),
            media.url.as_deref(),
            options.host.as_deref(),
        )?;
        self.download_to(
            &url,
            Keys::derive(&media.key, media.kind)?,
            options.range,
            options.headers.clone(),
            output,
        )
        .await
    }
    /// Upstream's standalone `downloadContentFromMessage`: download and
    /// decrypt media described by a [`super::Downloadable`] (for example one
    /// taken from a quoted message), from `options.host`, a trusted URL's
    /// host or the default host.
    pub async fn download_content_to<W>(
        &self,
        media: &super::Downloadable,
        options: &super::DownloadOptions,
        output: W,
    ) -> Result<u64, Error>
    where
        W: AsyncWrite + Unpin + Send + 'static,
    {
        let url = super::download_url(
            media.direct_path.as_deref(),
            media.url.as_deref(),
            options.host.as_deref(),
        )?;
        self.download_to(
            &url,
            Keys::derive(&media.key, media.kind)?,
            options.range,
            options.headers.clone(),
            output,
        )
        .await
    }
    /// Download remote plaintext and encrypt directly to owned temporary files.
    pub async fn encrypt_remote(
        &self,
        url: &str,
        headers: HeaderMap,
        kind: MediaType,
        save_original: bool,
    ) -> Result<EncryptedFile, Error> {
        let response = self.get(url, headers).await?;
        let input = StreamReader::new(
            response
                .bytes_stream()
                .map(|r| r.map_err(std::io::Error::other)),
        );
        let input = SyncIoBridge::new(input);
        tokio::task::spawn_blocking(move || EncryptedFile::encrypt(input, kind, save_original))
            .await
            .map_err(|_| Error::Task)?
    }
    pub async fn post_file(
        &self,
        mut request: UploadRequest,
    ) -> Result<Option<UploadResponse>, Error> {
        for redirect_count in 0..=5 {
            let file = tokio::fs::File::open(&request.path).await?;
            let length = file.metadata().await?.len();
            let mut headers = request.headers.clone();
            headers.insert(CONTENT_LENGTH, length.into());
            let activity = Activity::default();
            let sent = activity.clone();
            let body = ReaderStream::with_capacity(file, 64 * 1024).inspect(move |_| sent.note());
            let request_sent = self
                .upload
                .post(&request.url)
                .headers(headers)
                .body(reqwest::Body::wrap_stream(body))
                .send();
            let idle = request.timeout.unwrap_or(UPLOAD_IDLE_TIMEOUT);
            let mut response = activity.limit(idle, request_sent).await?;
            if response.status().is_redirection()
                && let Some(location) = response.headers().get(LOCATION)
            {
                if redirect_count == 5 {
                    return Err(Error::Redirects);
                }
                let current = url::Url::parse(&request.url).map_err(|_| Error::Redirect)?;
                let next = current
                    .join(location.to_str().map_err(|_| Error::Redirect)?)
                    .map_err(|_| Error::Redirect)?;
                // Credentials stay with the origin they were given for: each hop to
                // another origin drops them, and they don't come back (upstream
                // 7.3.0, 09548486 and 49c8d2ef).
                if next.origin() != current.origin() {
                    for name in [AUTHORIZATION, COOKIE, PROXY_AUTHORIZATION] {
                        request.headers.remove(name);
                    }
                }
                request.url = next.into();
                continue;
            }
            // The Node uploader parses JSON even on a non-2xx status, and treats invalid JSON as absent.
            let mut bytes = Vec::new();
            while let Some(chunk) = activity.limit(idle, response.chunk()).await? {
                bytes.extend_from_slice(&chunk);
            }
            return Ok(serde_json::from_slice(&bytes).ok());
        }
        Err(Error::Redirects)
    }
}
/// When a connection last moved data.
#[derive(Clone)]
struct Activity(Arc<Mutex<Instant>>);
impl Default for Activity {
    fn default() -> Self {
        Self(Arc::new(Mutex::new(Instant::now())))
    }
}
impl Activity {
    fn note(&self) {
        if let Ok(mut last) = self.0.lock() {
            *last = Instant::now();
        }
    }
    /// Run a step, giving up once nothing has moved for `idle`; zero never does.
    async fn limit<T>(
        &self,
        idle: Duration,
        step: impl Future<Output = Result<T, reqwest::Error>>,
    ) -> Result<T, Error> {
        self.note();
        let stalled = async {
            if idle.is_zero() {
                std::future::pending::<()>().await;
            }
            loop {
                let last = self.0.lock().map_or_else(|e| *e.into_inner(), |last| *last);
                let deadline = last + idle;
                if deadline <= Instant::now() {
                    return;
                }
                tokio::time::sleep_until(deadline).await;
            }
        };
        tokio::select! {
            result = step => Ok(result?),
            () = stalled => Err(Error::UploadTimeout),
        }
    }
}
impl UploadTransport for HttpClient {
    fn upload<'a>(
        &'a self,
        request: UploadRequest,
    ) -> BoxFuture<'a, Result<Option<UploadResponse>, Error>> {
        Box::pin(self.post_file(request))
    }
}
