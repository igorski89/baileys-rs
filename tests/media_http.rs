use baileys_rs::{defaults, media::*};
use futures_util::future::BoxFuture;
use reqwest::header::HeaderMap;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    path::Path,
    sync::{Arc, Mutex},
    time::{Duration, SystemTime},
};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};

fn info(v: &Value) -> MediaConnection {
    MediaConnection {
        hosts: v["hosts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|h| UploadHost {
                hostname: h["hostname"].as_str().unwrap().into(),
                max_content_length_bytes: h["maxContentLengthBytes"].as_f64().unwrap(),
            })
            .collect(),
        auth: v["auth"].as_str().unwrap().into(),
        ttl_seconds: 60.0,
        fetched_at: SystemTime::UNIX_EPOCH,
    }
}
struct Scripted {
    actions: Mutex<Vec<Value>>,
    requests: Mutex<Vec<UploadRequest>>,
}
impl UploadTransport for Scripted {
    fn upload<'a>(
        &'a self,
        request: UploadRequest,
    ) -> BoxFuture<'a, Result<Option<UploadResponse>, Error>> {
        self.requests.lock().unwrap().push(request);
        let action = self.actions.lock().unwrap().remove(0);
        Box::pin(async move {
            if action.get("error").is_some() {
                Err(Error::HttpStatus(503))
            } else {
                Ok(action
                    .get("result")
                    .map(|v| serde_json::from_value(v.clone()).unwrap()))
            }
        })
    }
}
#[tokio::test]
async fn upload_host_retry_and_auth_refresh_match_original_upstream() {
    let cases: Value = serde_json::from_str(include_str!("fixtures/media_upload.json")).unwrap();
    for case in cases.as_array().unwrap() {
        let transport = Scripted {
            actions: Mutex::new(case["actions"].as_array().unwrap().clone()),
            requests: Mutex::new(Vec::new()),
        };
        let options = UploadOptions {
            custom_hosts: case
                .get("custom")
                .map(|v| info(&serde_json::json!({"hosts":v,"auth":""})).hosts)
                .unwrap_or_default(),
            headers: [
                ("Origin", "override"),
                ("Content-Type", "wrong"),
                ("Custom", "value"),
            ]
            .into_iter()
            .map(|(k, v)| (k.parse().unwrap(), v.parse().unwrap()))
            .collect(),
            timeout: Some(Duration::from_millis(500)),
            newsletter: false,
        };
        let refreshes = Arc::new(Mutex::new(Vec::new()));
        let initial = info(&case["initial"]);
        let updated = info(&case["updated"]);
        let refresh_error = case["refreshError"].as_bool() == Some(true);
        let result = upload_with(
            &transport,
            Path::new("/synthetic/file"),
            MediaType::Image,
            "+/==",
            &options,
            |force| {
                refreshes.lock().unwrap().push(force);
                let conn = if force {
                    updated.clone()
                } else {
                    initial.clone()
                };
                async move {
                    if force && refresh_error {
                        Err(Error::Node("refresh failure"))
                    } else {
                        Ok(conn)
                    }
                }
            },
        )
        .await;
        assert_eq!(
            *refreshes.lock().unwrap(),
            serde_json::from_value::<Vec<bool>>(case["refreshes"].clone()).unwrap(),
            "{case}"
        );
        if case.get("error").is_some() {
            assert_eq!(result.unwrap_err().status_code(), Some(500));
        } else {
            assert_eq!(
                result.unwrap(),
                serde_json::from_value::<UploadResponse>(serde_json::json!({
                    "url":case["result"]["mediaUrl"], "direct_path":case["result"]["directPath"],
                    "meta_hmac":case["result"]["meta_hmac"], "ts":case["result"]["ts"], "fbid":case["result"]["fbid"]
                })).unwrap()
            );
        }
        let requests = transport.requests.lock().unwrap();
        assert_eq!(requests.len(), case["requests"].as_array().unwrap().len());
        for (actual, expected) in requests.iter().zip(case["requests"].as_array().unwrap()) {
            assert_eq!(actual.url, expected["url"].as_str().unwrap());
            assert_eq!(
                actual.path,
                Path::new(expected["filePath"].as_str().unwrap())
            );
            for (name, value) in expected["headers"].as_object().unwrap() {
                assert_eq!(actual.headers.get(name).unwrap(), value.as_str().unwrap());
            }
            assert_eq!(
                actual.timeout.unwrap().as_millis(),
                expected["timeoutMs"].as_u64().unwrap() as u128
            );
        }
    }
}
#[derive(Debug)]
struct Request {
    method: String,
    path: String,
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}
struct Reply {
    status: u16,
    headers: Vec<(&'static str, String)>,
    body: Vec<u8>,
    delay: Duration,
}
fn reply(status: u16, body: Vec<u8>) -> Reply {
    Reply {
        status,
        headers: vec![],
        body,
        delay: Duration::ZERO,
    }
}
async fn server(replies: Vec<Reply>) -> (String, tokio::task::JoinHandle<Vec<Request>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    (url, serve(listener, replies))
}
fn serve(listener: TcpListener, replies: Vec<Reply>) -> tokio::task::JoinHandle<Vec<Request>> {
    tokio::spawn(async move {
        let mut requests = Vec::new();
        for reply in replies {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut bytes = Vec::new();
            while !bytes.ends_with(b"\r\n\r\n") {
                bytes.push(socket.read_u8().await.unwrap());
                assert!(bytes.len() < 16384);
            }
            let head = String::from_utf8(bytes).unwrap();
            let mut lines = head.split("\r\n");
            let mut first = lines.next().unwrap().split(' ');
            let method = first.next().unwrap().to_owned();
            let path = first.next().unwrap().to_owned();
            let headers: BTreeMap<_, _> = lines
                .filter_map(|s| s.split_once(':'))
                .map(|(k, v)| (k.to_ascii_lowercase(), v.trim().to_owned()))
                .collect();
            let mut body = vec![
                0;
                headers
                    .get("content-length")
                    .map(|s| s.parse().unwrap())
                    .unwrap_or(0)
            ];
            socket.read_exact(&mut body).await.unwrap();
            requests.push(Request {
                method,
                path,
                headers,
                body,
            });
            tokio::time::sleep(reply.delay).await;
            let mut head = format!(
                "HTTP/1.1 {} Test\r\nContent-Length: {}\r\nConnection: close\r\n",
                reply.status,
                reply.body.len()
            );
            for (key, value) in reply.headers {
                head += &format!("{key}: {value}\r\n");
            }
            head += "\r\n";
            if socket.write_all(head.as_bytes()).await.is_ok() {
                let _ = socket.write_all(&reply.body).await;
            }
        }
        requests
    })
}
fn upload_request(url: String, path: &Path) -> UploadRequest {
    UploadRequest {
        url,
        path: path.to_owned(),
        headers: HeaderMap::new(),
        timeout: Some(Duration::from_secs(3)),
    }
}
#[tokio::test]
async fn http_upload_streams_and_replays_post_on_all_redirect_types() {
    tokio::time::timeout(Duration::from_secs(8), async {
        let plain: Vec<_> = (0..1_048_577).map(|i| (i % 251) as u8).collect();
        let file = EncryptedFile::encrypt(&plain[..], MediaType::Document, false).unwrap();
        let encrypted = std::fs::read(file.encrypted.path()).unwrap();
        let mut first = reply(301, Vec::new());
        first.headers.push(("Location", "/second".into()));
        let mut second = reply(303, Vec::new());
        second.headers.push(("Location", "/third".into()));
        let (url, server) = server(vec![
            first,
            second,
            reply(500, br#"{"direct_path":"/accepted"}"#.to_vec()),
        ])
        .await;
        let mut request = upload_request(format!("{url}/first"), file.encrypted.path());
        request
            .headers
            .insert("Content-Length", "1".parse().unwrap());
        request.timeout = Some(Duration::ZERO);
        let response = HttpClient::new()
            .unwrap()
            .post_file(request)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.direct_path.as_deref(), Some("/accepted"));
        let requests = server.await.unwrap();
        assert_eq!(requests.len(), 3);
        for (request, path) in requests.iter().zip(["/first", "/second", "/third"]) {
            assert_eq!(request.method, "POST");
            assert_eq!(request.path, path);
            assert_eq!(request.body, encrypted);
            assert_eq!(
                request.headers["content-length"],
                encrypted.len().to_string()
            );
        }
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn upload_redirects_keep_credentials_off_other_origins() {
    tokio::time::timeout(Duration::from_secs(8), async {
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), b"payload").unwrap();
        let home = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let away = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let home_url = format!("http://{}", home.local_addr().unwrap());
        let away_url = format!("http://{}", away.local_addr().unwrap());
        let redirect = |status, location: String| {
            let mut r = reply(status, Vec::new());
            r.headers.push(("Location", location));
            r
        };
        let home_server = serve(
            home,
            vec![
                redirect(302, "/second".into()),
                redirect(307, format!("{away_url}/away")),
                reply(200, br#"{"url":"done"}"#.to_vec()),
            ],
        );
        let away_server = serve(away, vec![redirect(307, format!("{home_url}/back"))]);
        let mut request = upload_request(format!("{home_url}/first"), file.path());
        for (name, value) in [
            ("authorization", "Bearer secret"),
            ("cookie", "session=1"),
            ("proxy-authorization", "Basic abc"),
            ("x-api-key", "kept"),
        ] {
            request.headers.insert(name, value.parse().unwrap());
        }
        let response = HttpClient::new()
            .unwrap()
            .post_file(request)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(response.url.as_deref(), Some("done"));
        let home_requests = home_server.await.unwrap();
        let away_requests = away_server.await.unwrap();
        let paths: Vec<_> = home_requests.iter().map(|r| r.path.as_str()).collect();
        assert_eq!(paths, ["/first", "/second", "/back"]);
        // A same-origin redirect keeps them; once a hop left the origin they
        // stay off, even back at the first origin, as upstream's.
        for (request, kept) in home_requests.iter().zip([true, true, false]) {
            for (name, value) in [
                ("authorization", "Bearer secret"),
                ("cookie", "session=1"),
                ("proxy-authorization", "Basic abc"),
            ] {
                assert_eq!(
                    request.headers.get(name).map(String::as_str),
                    kept.then_some(value),
                    "{name} {}",
                    request.path
                );
            }
            assert_eq!(request.headers["x-api-key"], "kept");
            assert_eq!(request.body, b"payload");
        }
        let [away] = away_requests.as_slice() else {
            panic!("{away_requests:?}")
        };
        assert_eq!(away.path, "/away");
        assert_eq!(away.headers["x-api-key"], "kept");
        assert_eq!(away.body, b"payload");
        for name in ["authorization", "cookie", "proxy-authorization"] {
            assert!(!away.headers.contains_key(name), "{name}");
        }
    })
    .await
    .unwrap();
}
fn hex(v: &Value) -> Vec<u8> {
    v.as_str()
        .unwrap()
        .as_bytes()
        .as_chunks::<2>()
        .0
        .iter()
        .map(|s| u8::from_str_radix(std::str::from_utf8(s).unwrap(), 16).unwrap())
        .collect()
}
#[tokio::test]
async fn http_download_ranges_and_remote_encryption_use_real_streams() {
    tokio::time::timeout(Duration::from_secs(8), async {
        let f: Value = serde_json::from_str(include_str!("fixtures/media.json")).unwrap();
        let sample = f["encrypted"]
            .as_array()
            .unwrap()
            .iter()
            .find(|e| e["type"] == "image" && e["length"] == 257)
            .unwrap();
        let encrypted = hex(&sample["encrypted"]);
        let keys = Keys::derive(
            &std::array::from_fn::<_, 32, _>(|i| i as u8),
            MediaType::Image,
        )
        .unwrap();
        let client = HttpClient::new().unwrap();
        for case in f["ranges"].as_array().unwrap() {
            let range = Range {
                start_byte: case["range"]["startByte"].as_u64(),
                end_byte: case["range"]["endByte"].as_u64(),
            };
            let plan = DownloadPlan::new(range).unwrap();
            let body = if plan.range_header().is_some() {
                let start = (plan.fetch_start as usize).min(encrypted.len());
                let end = plan
                    .fetch_end
                    .map(|e| (e as usize + 1).min(encrypted.len()))
                    .unwrap_or(encrypted.len());
                encrypted[start.min(end)..end].to_vec()
            } else {
                encrypted.clone()
            };
            let (url, server) = server(vec![reply(206, body)]).await;
            let (mut reader, writer) = tokio::io::duplex(31);
            let read = tokio::spawn(async move {
                let mut out = Vec::new();
                reader.read_to_end(&mut out).await.unwrap();
                out
            });
            let headers = [("Origin".parse().unwrap(), "override".parse().unwrap())]
                .into_iter()
                .collect();
            let result = client
                .download_to(&url, keys.clone(), range, headers, writer)
                .await;
            let out = read.await.unwrap();
            if case.get("error").is_some() {
                assert!(result.is_err());
            } else {
                assert_eq!(result.unwrap(), out.len() as u64);
                assert_eq!(out, hex(&case["output"]));
            }
            let requests = server.await.unwrap();
            assert_eq!(requests[0].headers["origin"], defaults::DEFAULT_ORIGIN);
            assert_eq!(
                requests[0].headers.get("range"),
                plan.range_header().as_ref()
            );
        }
        let plain: Vec<_> = (0..131_079).map(|i| (i % 251) as u8).collect();
        let (url, server) = server(vec![reply(200, plain.clone())]).await;
        let encrypted = client
            .encrypt_remote(&url, HeaderMap::new(), MediaType::Video, true)
            .await
            .unwrap();
        let keys = Keys::derive(encrypted.media_key.as_ref(), MediaType::Video).unwrap();
        assert_eq!(
            decrypt_verified(&std::fs::read(encrypted.encrypted.path()).unwrap(), &keys).unwrap(),
            plain
        );
        assert_eq!(
            std::fs::read(encrypted.original.as_ref().unwrap().path()).unwrap(),
            plain
        );
        assert_eq!(server.await.unwrap()[0].method, "GET");
    })
    .await
    .unwrap();
}
#[tokio::test]
async fn http_errors_invalid_json_timeout_and_redirect_limit_are_reported() {
    let client = HttpClient::new().unwrap();
    let file = tempfile::NamedTempFile::new().unwrap();
    let (url, task) = server(vec![reply(404, Vec::new())]).await;
    assert_eq!(
        client
            .get(&url, HeaderMap::new())
            .await
            .unwrap_err()
            .status_code(),
        Some(404)
    );
    task.await.unwrap();
    let (url, task) = server(vec![reply(200, b"bad JSON".to_vec())]).await;
    assert!(
        client
            .post_file(upload_request(url, file.path()))
            .await
            .unwrap()
            .is_none()
    );
    task.await.unwrap();
    let mut slow = reply(200, Vec::new());
    slow.delay = Duration::from_millis(200);
    let (url, task) = server(vec![slow]).await;
    let mut request = upload_request(url, file.path());
    request.timeout = Some(Duration::from_millis(20));
    assert!(matches!(
        client.post_file(request).await,
        Err(Error::UploadTimeout)
    ));
    task.abort();
    let replies = (0..6)
        .map(|_| {
            let mut r = reply(302, Vec::new());
            r.headers.push(("Location", "/loop".into()));
            r
        })
        .collect();
    let (url, task) = server(replies).await;
    assert!(matches!(
        client.post_file(upload_request(url, file.path())).await,
        Err(Error::Redirects)
    ));
    assert_eq!(task.await.unwrap().len(), 6);
}
#[test]
fn media_connection_ttl_number_parsing_and_redacted_debug() {
    use baileys_rs::binary::{BinaryNode, NodeContent};
    let query = MediaConnection::query();
    assert_eq!(query.attrs["xmlns"], "w:m");
    let source: Value =
        serde_json::from_str(include_str!("fixtures/media_connection.json")).unwrap();
    assert_eq!(
        query.attrs,
        serde_json::from_value::<indexmap::IndexMap<String, String>>(
            source["queries"][0]["attrs"].clone()
        )
        .unwrap()
    );
    let response = BinaryNode::new("iq").with_content(NodeContent::Children(vec![
        BinaryNode::new("media_conn")
            .attr("ttl", "0.5")
            .attr("auth", "secret-auth")
            .with_content(NodeContent::Children(vec![
                BinaryNode::new("host")
                    .attr("hostname", "host")
                    .attr("maxContentLengthBytes", "bad"),
            ])),
    ]));
    let connection = MediaConnection::parse(&response, SystemTime::UNIX_EPOCH).unwrap();
    assert!(connection.hosts[0].max_content_length_bytes.is_nan());
    assert!(!connection.expired_at(SystemTime::UNIX_EPOCH + Duration::from_millis(500)));
    assert!(connection.expired_at(SystemTime::UNIX_EPOCH + Duration::from_millis(501)));
    assert!(!format!("{connection:?}").contains("secret-auth"));
    assert!(MediaConnection::parse(&BinaryNode::new("iq"), SystemTime::now()).is_err());
}

#[tokio::test]
async fn a_silent_server_fails_the_download() {
    tokio::time::timeout(Duration::from_secs(8), async {
        for head in [
            &b""[..],
            b"HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\npart",
        ] {
            let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}", listener.local_addr().unwrap());
            // Sends part of an answer (or nothing), then keeps the connection open.
            let server = tokio::spawn(async move {
                let mut stream = listener.accept().await.unwrap().0;
                stream.write_all(head).await.unwrap();
                std::future::pending::<()>().await;
            });
            let client = HttpClient::with_read_timeout(Duration::from_millis(200)).unwrap();
            let keys = Keys::derive(&[7; 32], MediaType::AppState).unwrap();
            let result = client
                .download_to(
                    &url,
                    keys,
                    Range::default(),
                    HeaderMap::new(),
                    tokio::io::sink(),
                )
                .await;
            assert!(result.is_err());
            server.abort();
        }
    })
    .await
    .unwrap();
}

/// Upstream 7.2.0, #3024: the limit is on silence, not on the whole upload, and
/// a host that went silent makes room for the next one.
#[tokio::test]
async fn a_stalled_host_is_given_up_but_a_slow_one_is_not() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    tokio::time::timeout(Duration::from_secs(30), async {
        let length = 16 * 1024 * 1024;
        let file = tempfile::NamedTempFile::new().unwrap();
        std::fs::write(file.path(), vec![7; length]).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            // The first reads nothing after the start and stays connected.
            let (mut stalled, _) = listener.accept().await.unwrap();
            stalled.read_exact(&mut [0; 64]).await.unwrap();
            // The second keeps reading, for longer than the limit in all.
            let (mut slow, _) = listener.accept().await.unwrap();
            let mut read = 0;
            let mut pause_at = 1024 * 1024;
            let mut buffer = vec![0; 1024 * 1024];
            while read < length {
                read += slow.read(&mut buffer).await.unwrap();
                // A pause at every megabyte crossed: 16 of 200 ms each, so the whole
                // upload outlasts the limit while no single silence reaches it. The
                // margins are wide because a busy machine stretches every silence.
                while read >= pause_at {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    pause_at += 1024 * 1024;
                }
            }
            let body = br#"{"url":"done"}"#;
            let head = format!("HTTP/1.1 200 OK\r\nContent-Length: {}\r\n\r\n", body.len());
            slow.write_all(head.as_bytes()).await.unwrap();
            slow.write_all(body).await.unwrap();
            // Kept open until the client has the answer: `read` counted the
            // request head too, so a few body bytes are still unread, and
            // closing now would reset the connection under the response.
            (stalled, slow)
        });
        let client = HttpClient::new().unwrap();
        let mut request = upload_request(url, file.path());
        request.timeout = Some(Duration::from_secs(2));
        let started = std::time::Instant::now();
        assert!(matches!(
            client.post_file(request.clone()).await,
            Err(Error::UploadTimeout)
        ));
        assert!(started.elapsed() >= Duration::from_secs(2));
        let started = std::time::Instant::now();
        let response = client.post_file(request).await.unwrap().unwrap();
        assert_eq!(response.url.as_deref(), Some("done"));
        assert!(
            started.elapsed() > Duration::from_secs(2),
            "the slow host was not slow enough to prove anything: {:?}",
            started.elapsed()
        );
        server.await.unwrap();
    })
    .await
    .unwrap();
}

/// Channel uploads (`UploadOptions::newsletter`) go to the URLs upstream
/// 7.3.1's uploader used in tests/fixtures/channels.json; without the flag
/// the same upload keeps the chat path. The answer's handle (when a
/// non-empty string) and server thumbnail are kept.
#[tokio::test]
async fn channel_uploads_use_upstreams_urls_and_keep_the_handle() {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/channels.json")).unwrap();
    let connection = MediaConnection {
        hosts: vec![UploadHost {
            hostname: "upload.example.test".into(),
            max_content_length_bytes: 1024.0,
        }],
        auth: "test-auth".into(),
        ttl_seconds: 60.0,
        fetched_at: SystemTime::UNIX_EPOCH,
    };
    for (name, kind) in [
        ("media image", MediaType::Image),
        ("media ptt", MediaType::Ptt),
        ("media audio", MediaType::Audio),
        ("media video", MediaType::Video),
        ("media gif", MediaType::Gif),
        ("media ptv", MediaType::VideoNote),
        ("media document", MediaType::Document),
        ("media sticker", MediaType::Sticker),
    ] {
        let case = fixture["send"]
            .as_array()
            .unwrap()
            .iter()
            .find(|c| c["name"] == name)
            .unwrap();
        let upload = &case["steps"][0]["uploads"][0];
        let body: Vec<u8> = (0..upload["body"].as_str().unwrap().len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&upload["body"].as_str().unwrap()[i..i + 2], 16).unwrap())
            .collect();
        let hash = base64::Engine::encode(
            &base64::engine::general_purpose::STANDARD,
            baileys_rs::crypto::sha256(&body),
        );
        for newsletter in [true, false] {
            let transport = Scripted {
                actions: Mutex::new(vec![serde_json::json!({"result": {
                    "direct_path": "/media/example",
                    "handle": "upload-handle",
                    "thumbnail_info": {"thumbnail_direct_path": "/thumb", "thumbnail_sha256": "dA=="}
                }})]),
                requests: Mutex::new(Vec::new()),
            };
            let options = UploadOptions {
                newsletter,
                ..Default::default()
            };
            let response = upload_with(&transport, Path::new("/f"), kind, &hash, &options, |_| {
                let connection = connection.clone();
                async move { Ok(connection) }
            })
            .await
            .unwrap();
            let url = transport.requests.lock().unwrap()[0].url.clone();
            if newsletter {
                assert_eq!(url, upload["url"].as_str().unwrap(), "{name}");
            } else {
                assert_eq!(
                    url,
                    upload_url("upload.example.test", kind, &hash, "test-auth"),
                    "{name}"
                );
            }
            assert_eq!(response.handle.as_deref(), Some("upload-handle"));
            let thumb = response.thumbnail_info.unwrap();
            assert_eq!(thumb.thumbnail_direct_path.as_deref(), Some("/thumb"));
            assert_eq!(thumb.thumbnail_sha256.as_deref(), Some("dA=="));
        }
    }
    for handle in [serde_json::json!(""), serde_json::json!(5), Value::Null] {
        let response: UploadResponse =
            serde_json::from_value(serde_json::json!({"direct_path": "/p", "handle": handle}))
                .unwrap();
        assert_eq!(response.handle, None);
    }
}
