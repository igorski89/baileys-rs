//! Fetching for link previews, as upstream 7.0.2's fetchPreviewResource
//! (GHSA-cwvh-p3gm-x27q): every hop, redirects included, must be http(s) and
//! resolve to public addresses only. The address is checked before each
//! request (which also covers IP literals) and again when the connection is
//! made, through a resolver that refuses non-public answers, so a host can't
//! pass the check and then resolve somewhere else.
use super::Error;
use crate::media::HttpClient;
use std::{
    net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr},
    sync::Arc,
    time::Duration,
};

const MAX_PREVIEW_REDIRECTS: usize = 5;
/// Only the `<head>` matters for a preview; pages are read up to this many bytes.
pub(crate) const MAX_PREVIEW_HTML_BYTES: usize = 2 * 1024 * 1024;

/// Whether a link preview may reach this address: not loopback, private,
/// link-local, shared, documentation, multicast, reserved or another
/// non-public range (upstream's NON_PUBLIC_ADDRESSES). An IPv4-mapped IPv6
/// address is judged as its IPv4 address.
pub fn is_public_address(address: IpAddr) -> bool {
    match address {
        IpAddr::V4(v4) => is_public_v4(v4),
        IpAddr::V6(v6) => match v6.to_ipv4_mapped() {
            Some(v4) => is_public_v4(v4),
            None => is_public_v6(v6),
        },
    }
}
fn in_v4(address: Ipv4Addr, network: [u8; 4], prefix: u32) -> bool {
    let mask = u32::MAX.checked_shl(32 - prefix).unwrap_or(0);
    u32::from(address) & mask == u32::from(Ipv4Addr::from(network)) & mask
}
fn is_public_v4(address: Ipv4Addr) -> bool {
    ![
        ([0, 0, 0, 0], 8),
        ([10, 0, 0, 0], 8),
        ([100, 64, 0, 0], 10),
        ([127, 0, 0, 0], 8),
        ([169, 254, 0, 0], 16),
        ([172, 16, 0, 0], 12),
        ([192, 0, 0, 0], 24),
        ([192, 0, 2, 0], 24),
        ([192, 168, 0, 0], 16),
        ([198, 18, 0, 0], 15),
        ([198, 51, 100, 0], 24),
        ([203, 0, 113, 0], 24),
        ([224, 0, 0, 0], 4),
        ([240, 0, 0, 0], 4),
    ]
    .iter()
    .any(|(network, prefix)| in_v4(address, *network, *prefix))
}
fn is_public_v6(address: Ipv6Addr) -> bool {
    let in_v6 = |network: [u16; 8], prefix: u32| {
        let mask = u128::MAX.checked_shl(128 - prefix).unwrap_or(0);
        u128::from(address) & mask == u128::from(Ipv6Addr::from(network)) & mask
    };
    ![
        // unspecified, loopback and IPv4-compatible (::a.b.c.d)
        ([0, 0, 0, 0, 0, 0, 0, 0], 96),
        // IPv4-translated (SIIT)
        ([0, 0, 0, 0, 0xffff, 0, 0, 0], 96),
        // NAT64, well-known and local-use prefixes
        ([0x64, 0xff9b, 0, 0, 0, 0, 0, 0], 96),
        ([0x64, 0xff9b, 1, 0, 0, 0, 0, 0], 48),
        ([0x100, 0, 0, 0, 0, 0, 0, 0], 64),
        ([0x2001, 0xdb8, 0, 0, 0, 0, 0, 0], 32),
        ([0x3fff, 0, 0, 0, 0, 0, 0, 0], 20),
        ([0x2002, 0, 0, 0, 0, 0, 0, 0], 16),
        ([0xfc00, 0, 0, 0, 0, 0, 0, 0], 7),
        ([0xfe80, 0, 0, 0, 0, 0, 0, 0], 10),
        // deprecated site-local
        ([0xfec0, 0, 0, 0, 0, 0, 0, 0], 10),
        ([0xff00, 0, 0, 0, 0, 0, 0, 0], 8),
    ]
    .iter()
    .any(|(network, prefix)| in_v6(*network, *prefix))
}

/// Which addresses a preview may reach, and how names resolve. The defaults
/// are `is_public_address` and the system resolver; tests against local
/// servers replace them (`HttpClient::with_preview_address_check` and
/// `with_preview_host`).
#[derive(Debug, Clone)]
pub(crate) struct Policy {
    pub(crate) check: fn(IpAddr) -> bool,
    pub(crate) hosts: Vec<(String, IpAddr)>,
}
impl Default for Policy {
    fn default() -> Self {
        Self {
            check: is_public_address,
            hosts: vec![],
        }
    }
}
async fn resolve_checked(host: &str, policy: &Policy) -> Result<Vec<SocketAddr>, Error> {
    let fixed: Vec<SocketAddr> = policy
        .hosts
        .iter()
        .filter(|(name, _)| name.eq_ignore_ascii_case(host))
        .map(|(_, address)| SocketAddr::new(*address, 0))
        .collect();
    let addresses = if fixed.is_empty() {
        tokio::net::lookup_host((host, 0))
            .await
            .map_err(|error| Error::Fetch(error.to_string()))?
            .collect()
    } else {
        fixed
    };
    if addresses.is_empty() || addresses.iter().any(|a| !(policy.check)(a.ip())) {
        return Err(Error::NotPublic);
    }
    Ok(addresses)
}

/// Resolver for preview connections: an answer with any non-public address
/// fails the connection.
struct PublicOnlyResolver(Arc<Policy>);
impl reqwest::dns::Resolve for PublicOnlyResolver {
    fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
        let policy = self.0.clone();
        Box::pin(async move {
            let addresses = resolve_checked(name.as_str(), &policy)
                .await
                .map_err(|error| -> Box<dyn std::error::Error + Send + Sync> { Box::new(error) })?;
            Ok(Box::new(addresses.into_iter()) as reqwest::dns::Addrs)
        })
    }
}
pub(crate) fn preview_client(
    read_timeout: Duration,
    policy: Arc<Policy>,
) -> reqwest::Result<reqwest::Client> {
    reqwest::Client::builder()
        .redirect(reqwest::redirect::Policy::none())
        .read_timeout(read_timeout)
        .dns_resolver(Arc::new(PublicOnlyResolver(policy)))
        .build()
}

/// Upstream's assertPublicHttpUrl: `url` must be http(s), and every address
/// its host resolves to must be public. Returns the parsed URL.
pub async fn assert_public_http_url(url: &str) -> Result<url::Url, Error> {
    check_url(url, &Policy::default()).await
}
async fn check_url(url: &str, policy: &Policy) -> Result<url::Url, Error> {
    let parsed = url::Url::parse(url).map_err(|_| Error::InvalidUrl)?;
    if !matches!(parsed.scheme(), "http" | "https") {
        return Err(Error::Scheme);
    }
    match parsed.host() {
        Some(url::Host::Ipv4(v4)) if !(policy.check)(IpAddr::V4(v4)) => Err(Error::NotPublic),
        Some(url::Host::Ipv6(v6)) if !(policy.check)(IpAddr::V6(v6)) => Err(Error::NotPublic),
        Some(url::Host::Domain(name)) => {
            resolve_checked(name, policy).await?;
            Ok(parsed)
        }
        Some(_) => Ok(parsed),
        None => Err(Error::InvalidUrl),
    }
}

impl HttpClient {
    /// Fetch a link preview resource: checks every hop, follows at most five
    /// redirects (301/302/303/307/308 only) and fails on any other non-2xx
    /// status. `timeout` covers the whole exchange up to the response headers.
    pub async fn fetch_preview(
        &self,
        url: &str,
        timeout: Duration,
    ) -> Result<reqwest::Response, Error> {
        tokio::time::timeout(timeout, self.fetch_preview_hops(url))
            .await
            .map_err(|_| Error::Fetch("link preview request timed out".into()))?
    }
    async fn fetch_preview_hops(&self, url: &str) -> Result<reqwest::Response, Error> {
        let (client, policy) = self.preview();
        let mut current = url.to_owned();
        for redirects in 0.. {
            let parsed = check_url(&current, policy).await?;
            let response = client.get(parsed.clone()).send().await.map_err(|error| {
                match error_source::<Error>(&error) {
                    Some(Error::NotPublic) => Error::NotPublic,
                    _ => Error::Fetch(error.to_string()),
                }
            })?;
            let status = response.status().as_u16();
            let location = response
                .headers()
                .get(reqwest::header::LOCATION)
                .and_then(|value| value.to_str().ok());
            if let (true, Some(location)) =
                (matches!(status, 301 | 302 | 303 | 307 | 308), location)
            {
                if redirects >= MAX_PREVIEW_REDIRECTS {
                    return Err(Error::Redirects);
                }
                current = parsed
                    .join(location)
                    .map_err(|_| Error::InvalidUrl)?
                    .to_string();
                continue;
            }
            if !response.status().is_success() {
                return Err(Error::Status(status));
            }
            return Ok(response);
        }
        unreachable!("the redirect loop returns")
    }
}
/// The first error of type `T` in an error's source chain.
fn error_source<'a, T: std::error::Error + 'static>(
    error: &'a (dyn std::error::Error + 'static),
) -> Option<&'a T> {
    let mut current = Some(error);
    while let Some(error) = current {
        if let Some(found) = error.downcast_ref::<T>() {
            return Some(found);
        }
        current = error.source();
    }
    None
}
