use baileys_rs::{
    link_preview::{self, Error, Page, Source},
    proto,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use futures_util::future::BoxFuture;
use serde_json::{Value, json};
use std::sync::Mutex;

// Serves the fixture's pages and mirrors its image stubs.
struct Pages<'a> {
    pages: &'a Value,
    fetched: Mutex<Vec<String>>,
}
/// The generator's DNS: an IP literal is itself, localhost is loopback, and
/// any other name is public. The address rule is the library's.
fn check(url: &str) -> Result<(), Error> {
    let parsed = url::Url::parse(url).map_err(|_| Error::InvalidUrl)?;
    let address = match parsed.host() {
        Some(url::Host::Ipv4(v4)) => std::net::IpAddr::V4(v4),
        Some(url::Host::Ipv6(v6)) => std::net::IpAddr::V6(v6),
        Some(url::Host::Domain("localhost")) => [127, 0, 0, 1].into(),
        _ => [93, 184, 215, 14].into(),
    };
    if link_preview::is_public_address(address) {
        Ok(())
    } else {
        Err(Error::NotPublic)
    }
}
impl Source for Pages<'_> {
    fn page<'a>(&'a self, url: &'a str) -> BoxFuture<'a, Result<Page, Error>> {
        Box::pin(async move {
            check(url)?;
            self.fetched.lock().unwrap().push(url.to_owned());
            let page = self
                .pages
                .get(url)
                .ok_or_else(|| Error::Fetch("fetch failed".into()))?;
            Ok(Page {
                url: page["url"].as_str().unwrap_or(url).to_owned(),
                content_type: page["type"].as_str().map(str::to_owned),
                body: page["body"].as_str().unwrap().to_owned(),
            })
        })
    }
    fn thumbnail<'a>(&'a self, url: &'a str, width: u32) -> BoxFuture<'a, Result<Vec<u8>, Error>> {
        Box::pin(async move {
            check(url)?;
            self.fetched.lock().unwrap().push(url.to_owned());
            if url.contains("unreachable") {
                return Err(Error::Image("image fetch failed".into()));
            }
            Ok(format!("thumbnail:{url}:{width}").into_bytes())
        })
    }
    fn upload<'a>(
        &'a self,
        url: &'a str,
    ) -> BoxFuture<'a, Result<Option<proto::message::ImageMessage>, Error>> {
        Box::pin(async move {
            check(url)?;
            self.fetched.lock().unwrap().push(url.to_owned());
            if url.contains("unreachable") {
                return Err(Error::Image("image fetch failed".into()));
            }
            if url.contains("plain") {
                return Ok(None);
            }
            Ok(Some(proto::message::ImageMessage {
                url: Some("https://mmg.whatsapp.net/hq".into()),
                direct_path: Some("/hq".into()),
                jpeg_thumbnail: (!url.contains("nothumb"))
                    .then(|| format!("hq:{url}").into_bytes()),
                width: Some(640),
                height: Some(480),
                ..Default::default()
            }))
        })
    }
}
fn buffer(bytes: &[u8]) -> Value {
    json!({"type": "Buffer", "data": STANDARD.encode(bytes)})
}
#[tokio::test]
async fn url_info_matches_original_detection_parsing_and_thumbnails() {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/link-preview.json")).unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 126);
    for case in cases {
        let source = Pages {
            pages: &fixture["pages"],
            fetched: Mutex::new(vec![]),
        };
        let result = link_preview::url_info(
            case["text"].as_str().unwrap(),
            link_preview::THUMBNAIL_WIDTH_PX,
            case["upload"].as_bool().unwrap(),
            &source,
        )
        .await;
        let fetched: Vec<_> = case["fetched"]
            .as_array()
            .unwrap()
            .iter()
            .map(|call| call["url"].as_str().unwrap().to_owned())
            .collect();
        assert_eq!(*source.fetched.lock().unwrap(), fetched, "{case}");
        assert_eq!(result.is_err(), !case["error"].is_null(), "{case}");
        let Ok(result) = result else { continue };
        let actual = result.map_or(Value::Null, |info| {
            let mut value = json!({
                "canonical-url": info.canonical_url,
                "matched-text": info.matched_text,
                "title": info.title,
            });
            if let Some(description) = info.description {
                value["description"] = json!(description);
            }
            if let Some(url) = info.original_thumbnail_url {
                value["originalThumbnailUrl"] = json!(url);
            }
            if let Some(thumbnail) = info.jpeg_thumbnail {
                value["jpegThumbnail"] = buffer(&thumbnail);
            }
            if let Some(image) = info.high_quality_thumbnail {
                let mut uploaded = json!({
                    "url": image.url, "directPath": image.direct_path,
                    "width": image.width, "height": image.height,
                });
                if let Some(thumbnail) = image.jpeg_thumbnail {
                    uploaded["jpegThumbnail"] = buffer(&thumbnail);
                }
                value["highQualityThumbnail"] = uploaded;
            }
            value
        });
        assert_eq!(actual, case["expected"], "{case}");
    }
}
#[tokio::test]
async fn page_fetch_follows_redirects_and_reports_final_url_type_and_lossy_body() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        for _ in 0..2 {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = vec![0; 2048];
            let read = stream.read(&mut request).await.unwrap();
            let request = String::from_utf8_lossy(&request[..read]).into_owned();
            let response: Vec<u8> = if request.starts_with("GET /start ") {
                b"HTTP/1.1 302 Found\r\nLocation: /final?x=1\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".to_vec()
            } else {
                assert!(request.starts_with("GET /final?x=1 "), "{request}");
                let body = b"<title>Caf\xe9 \xf0\x9f\x92\x9a</title>";
                let mut response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/html; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                    body.len()
                )
                .into_bytes();
                response.extend_from_slice(body);
                response
            };
            stream.write_all(&response).await.unwrap();
            stream.shutdown().await.unwrap();
        }
    });
    // Local servers are loopback, which previews refuse; this test allows it.
    let http = baileys_rs::media::HttpClient::new()
        .unwrap()
        .with_preview_address_check(|address| address.is_loopback())
        .unwrap();
    let response = http
        .fetch_preview(
            &format!("http://{address}/start"),
            std::time::Duration::from_secs(3),
        )
        .await
        .unwrap();
    let url = response.url().to_string();
    let content_type = response
        .headers()
        .get("content-type")
        .map(|value| value.to_str().unwrap().to_owned());
    let body = String::from_utf8_lossy(&response.bytes().await.unwrap()).into_owned();
    assert_eq!(url, format!("http://{address}/final?x=1"));
    assert_eq!(content_type.as_deref(), Some("text/html; charset=utf-8"));
    // Invalid UTF-8 is replaced, as fetch's text() does.
    assert_eq!(body, "<title>Caf\u{fffd} 💚</title>");
    let info = link_preview::page_info(&Page {
        url,
        content_type,
        body,
    })
    .unwrap();
    assert_eq!(info.title, "Caf\u{fffd} 💚");
    server.await.unwrap();
    // A server that never answers runs into the request timeout.
    let silent = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = silent.local_addr().unwrap();
    let hold = tokio::spawn(async move {
        let _stream = silent.accept().await.unwrap();
        tokio::time::sleep(std::time::Duration::from_secs(2)).await;
    });
    let result = http
        .fetch_preview(
            &format!("http://{address}/"),
            std::time::Duration::from_millis(100),
        )
        .await;
    assert!(result.is_err());
    hold.abort();
}

/// Upstream 7.0.2's assertPublicHttpUrl cases (link-preview.test.ts).
#[tokio::test]
async fn previews_only_reach_public_http_addresses() {
    for url in [
        "http://127.0.0.1/",
        "http://10.1.2.3/",
        "http://172.16.0.1/",
        "http://192.168.1.1/",
        "http://169.254.169.254/latest/meta-data",
        "http://100.64.0.1/",
        "http://0.0.0.0/",
        "http://[::1]/",
        "http://[fd00::1]/",
        "http://[fe80::1]/",
        "http://[::ffff:127.0.0.1]/",
        "http://[::7f00:1]/",
        "http://[fec0::1]/",
        "http://[64:ff9b:1::a9fe:a9fe]/",
        "http://[::ffff:0:7f00:1]/",
        "http://[3fff::1]/",
        "http://localhost:8080/",
    ] {
        let error = link_preview::assert_public_http_url(url).await.unwrap_err();
        assert_eq!(
            error.to_string(),
            "Link preview URL does not resolve to a public address",
            "{url}"
        );
        assert_eq!(error.status_code(), Some(403));
    }
    for url in ["file:///etc/passwd", "ftp://93.184.215.14/", "not a url"] {
        assert!(
            link_preview::assert_public_http_url(url).await.is_err(),
            "{url}"
        );
    }
    for url in ["https://93.184.215.14/", "https://[2606:4700:4700::1111]/"] {
        link_preview::assert_public_http_url(url).await.unwrap();
    }
}

/// A scripted local server: one reply per connection, recording each request line.
async fn script(
    replies: Vec<String>,
) -> (std::net::SocketAddr, tokio::task::JoinHandle<Vec<String>>) {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let mut lines = vec![];
        for reply in replies {
            let Ok(Ok((mut stream, _))) =
                tokio::time::timeout(std::time::Duration::from_millis(500), listener.accept())
                    .await
            else {
                break;
            };
            let mut request = vec![0; 2048];
            let read = stream.read(&mut request).await.unwrap();
            let request = String::from_utf8_lossy(&request[..read]).into_owned();
            lines.push(request.lines().next().unwrap_or("").to_owned());
            stream.write_all(reply.as_bytes()).await.unwrap();
            stream.shutdown().await.unwrap();
        }
        lines
    });
    (address, task)
}
fn redirect(status: u16, location: &str) -> String {
    format!(
        "HTTP/1.1 {status} R\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    )
}

#[tokio::test]
async fn preview_fetches_check_every_hop() {
    use baileys_rs::media::HttpClient;
    use std::time::Duration;
    let limit = Duration::from_secs(3);
    // The default check refuses the loopback server before connecting.
    let (address, server) = script(vec![redirect(302, "/x")]).await;
    let error = HttpClient::new()
        .unwrap()
        .fetch_preview(&format!("http://{address}/"), limit)
        .await
        .unwrap_err();
    assert!(matches!(error, link_preview::Error::NotPublic), "{error}");
    assert!(server.await.unwrap().is_empty());
    // Only 127.0.0.1 counts as public here: a redirect to 127.0.0.2 is refused.
    let http = HttpClient::new()
        .unwrap()
        .with_preview_address_check(|address| address == std::net::IpAddr::from([127, 0, 0, 1]))
        .unwrap();
    let (address, server) = script(vec![redirect(302, "http://127.0.0.2/private")]).await;
    let error = http
        .fetch_preview(&format!("http://{address}/"), limit)
        .await
        .unwrap_err();
    assert!(matches!(error, link_preview::Error::NotPublic), "{error}");
    assert_eq!(server.await.unwrap(), ["GET / HTTP/1.1"]);
    // A redirect to another scheme is refused.
    let (address, server) = script(vec![redirect(301, "ftp://127.0.0.1/x")]).await;
    let error = http
        .fetch_preview(&format!("http://{address}/"), limit)
        .await
        .unwrap_err();
    assert!(matches!(error, link_preview::Error::Scheme), "{error}");
    assert_eq!(server.await.unwrap().len(), 1);
    // Five redirects are followed, the sixth is refused.
    let (address, server) = script((0..6).map(|i| redirect(307, &format!("/{i}"))).collect()).await;
    let error = http
        .fetch_preview(&format!("http://{address}/"), limit)
        .await
        .unwrap_err();
    assert!(matches!(error, link_preview::Error::Redirects), "{error}");
    assert_eq!(server.await.unwrap().len(), 6);
    // A 304 with a Location is not a redirect, and fails like any non-2xx status.
    let (address, server) = script(vec![redirect(304, "/x")]).await;
    let error = http
        .fetch_preview(&format!("http://{address}/"), limit)
        .await
        .unwrap_err();
    assert!(matches!(error, link_preview::Error::Status(304)), "{error}");
    assert_eq!(error.status_code(), Some(502));
    assert_eq!(server.await.unwrap().len(), 1);
}
