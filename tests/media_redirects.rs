//! Upstream 7.0.2 (GHSA-j837-5w38-8ccf): media downloads follow at most five
//! redirects, only over https to the same host or a WhatsApp media host, and
//! drop credentials on another host. A full download checks the media MAC.
use baileys_rs::media::{Error, HttpClient, Keys, MediaType, Range};
use reqwest::header::{AUTHORIZATION, COOKIE, HeaderMap, HeaderValue};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        self,
        pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer},
    },
};

/// One response per connection; returns each request's head.
async fn tls_server(
    replies: Vec<(u16, Option<String>, Vec<u8>)>,
) -> (SocketAddr, tokio::task::JoinHandle<Vec<String>>) {
    let tls = rustls::ServerConfig::builder_with_provider(Arc::new(
        rustls::crypto::ring::default_provider(),
    ))
    .with_safe_default_protocol_versions()
    .unwrap()
    .with_no_client_auth()
    .with_single_cert(
        vec![CertificateDer::from(
            include_bytes!("fixtures/media-test-tls-cert.der").to_vec(),
        )],
        PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(
            include_bytes!("fixtures/media-test-tls-key.der").to_vec(),
        )),
    )
    .unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(tls));
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        let mut heads = vec![];
        for (status, location, body) in replies {
            let (socket, _) = listener.accept().await.unwrap();
            let mut socket = acceptor.accept(socket).await.unwrap();
            let mut head = Vec::new();
            while !head.ends_with(b"\r\n\r\n") {
                head.push(socket.read_u8().await.unwrap());
            }
            heads.push(String::from_utf8(head).unwrap().to_ascii_lowercase());
            let mut reply = format!(
                "HTTP/1.1 {status} Test\r\nContent-Length: {}\r\nConnection: close\r\n",
                body.len()
            );
            if let Some(location) = location {
                reply += &format!("Location: {location}\r\n");
            }
            reply += "\r\n";
            socket.write_all(reply.as_bytes()).await.unwrap();
            socket.write_all(&body).await.unwrap();
            socket.shutdown().await.unwrap();
        }
        heads
    });
    (address, task)
}
/// A client whose WhatsApp-style names all lead to the local server.
fn client(address: SocketAddr) -> HttpClient {
    let build = || {
        let mut builder = reqwest::Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .danger_accept_invalid_certs(true);
        for name in ["mmg.whatsapp.net", "media-b.whatsapp.net", "evil.example"] {
            builder = builder.resolve(name, address);
        }
        builder.build().unwrap()
    };
    HttpClient::with_clients(build(), build())
}
fn credentials() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(AUTHORIZATION, HeaderValue::from_static("Bearer secret"));
    headers.insert(COOKIE, HeaderValue::from_static("session=secret"));
    headers
}
fn sample() -> (Vec<u8>, Vec<u8>) {
    let f: serde_json::Value = serde_json::from_str(include_str!("fixtures/media.json")).unwrap();
    let case = f["encrypted"]
        .as_array()
        .unwrap()
        .iter()
        .find(|e| e["type"] == "image" && e["length"] == 257)
        .unwrap();
    let hex = |s: &serde_json::Value| {
        let s = s.as_str().unwrap();
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
            .collect::<Vec<u8>>()
    };
    (hex(&case["encrypted"]), hex(&case["plain"]))
}
fn keys() -> Keys {
    Keys::derive(
        &std::array::from_fn::<_, 32, _>(|i| i as u8),
        MediaType::Image,
    )
    .unwrap()
}
async fn download(client: &HttpClient, url: &str) -> Result<Vec<u8>, Error> {
    let (mut reader, writer) = tokio::io::duplex(1 << 16);
    let read = tokio::spawn(async move {
        let mut plain = Vec::new();
        reader.read_to_end(&mut plain).await.unwrap();
        plain
    });
    client
        .download_to(url, keys(), Range::default(), credentials(), writer)
        .await?;
    Ok(read.await.unwrap())
}

#[tokio::test]
async fn redirects_stay_on_whatsapp_hosts_and_drop_credentials_elsewhere() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (encrypted, plain) = sample();
        let (address, server) = tls_server(vec![
            (302, Some("/same".into()), vec![]),
            (
                307,
                Some("https://media-b.whatsapp.net/other".into()),
                vec![],
            ),
            (200, None, encrypted),
        ])
        .await;
        let client = client(address);
        assert_eq!(
            download(&client, "https://mmg.whatsapp.net/first")
                .await
                .unwrap(),
            plain
        );
        let heads = server.await.unwrap();
        assert!(heads[0].starts_with("get /first "));
        assert!(heads[1].starts_with("get /same "));
        assert!(heads[1].contains("authorization: bearer secret"));
        assert!(heads[1].contains("cookie: session=secret"));
        assert!(heads[2].starts_with("get /other "));
        assert!(!heads[2].contains("authorization:"));
        assert!(!heads[2].contains("cookie:"));
        assert!(heads[2].contains("origin: https://web.whatsapp.com"));
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn redirects_elsewhere_or_too_often_are_refused() {
    tokio::time::timeout(Duration::from_secs(10), async {
        for location in [
            "https://evil.example/x",
            "http://media-b.whatsapp.net/x",
            "https://media-b.whatsapp.net:8443/x",
            "https://user:pass@media-b.whatsapp.net/x",
            "https://a.whatsapp.net/x",
        ] {
            let (address, server) = tls_server(vec![(302, Some(location.into()), vec![])]).await;
            let error = download(&client(address), "https://mmg.whatsapp.net/first")
                .await
                .unwrap_err();
            assert_eq!(
                error.to_string(),
                "Media redirect is not allowed",
                "{location}"
            );
            assert_eq!(error.status_code(), Some(400));
            assert_eq!(server.await.unwrap().len(), 1, "{location}");
        }
        // five redirects are followed, the sixth is refused
        let (address, server) = tls_server(
            (0..6)
                .map(|i| (301, Some(format!("/{i}")), vec![]))
                .collect(),
        )
        .await;
        let error = download(&client(address), "https://mmg.whatsapp.net/first")
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "Media redirect is not allowed");
        assert_eq!(server.await.unwrap().len(), 6);
        // a 304 with a Location is not a redirect
        let (address, server) = tls_server(vec![(304, Some("/x".into()), vec![])]).await;
        assert!(matches!(
            download(&client(address), "https://mmg.whatsapp.net/first").await,
            Err(Error::HttpStatus(304))
        ));
        assert_eq!(server.await.unwrap().len(), 1);
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn a_tampered_download_fails_its_mac_check() {
    tokio::time::timeout(Duration::from_secs(10), async {
        let (mut encrypted, _) = sample();
        *encrypted.last_mut().unwrap() ^= 1;
        let (address, server) = tls_server(vec![(200, None, encrypted)]).await;
        let error = download(&client(address), "https://mmg.whatsapp.net/first")
            .await
            .unwrap_err();
        assert_eq!(error.to_string(), "Media MAC mismatch");
        server.await.unwrap();
    })
    .await
    .unwrap();
}
