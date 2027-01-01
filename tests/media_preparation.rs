use baileys_rs::{media::*, messages::generation, proto};
use futures_util::future::BoxFuture;
use prost::Message as _;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    path::PathBuf,
    sync::{Arc, Mutex},
};
fn fixture() -> Value {
    serde_json::from_str(include_str!("fixtures/media_preparation.json")).unwrap()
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
fn payload(kind: &str, message: proto::Message) -> Payload {
    match kind {
        "image" => Payload::Image(message.image_message.unwrap_or_default()),
        "video" => Payload::Video(message.video_message.unwrap_or_default()),
        "audio" => Payload::Audio(message.audio_message.unwrap_or_default()),
        "document" => Payload::Document(message.document_message.unwrap_or_default()),
        "sticker" => Payload::Sticker(message.sticker_message.unwrap_or_default()),
        _ => panic!(),
    }
}
#[derive(Clone)]
struct Hooks {
    mode: String,
    calls: Arc<Mutex<Vec<Value>>>,
    cache: Arc<Mutex<BTreeMap<String, Vec<u8>>>>,
    /// The clock, which decides whether a cache entry is fresh (upstream
    /// #3327 reuses one for two days).
    now_ms: i64,
}
impl Hooks {
    fn new(mode: &str) -> Self {
        Self {
            mode: mode.into(),
            calls: Default::default(),
            cache: Default::default(),
            now_ms: 1700000000123,
        }
    }
}
impl PrepareHooks for Hooks {
    fn thumbnail(&self, path: PathBuf, kind: MediaType) -> BoxFuture<'_, Result<Thumbnail, Error>> {
        self.calls
            .lock()
            .unwrap()
            .push(serde_json::json!({"kind":"thumbnail","type":kind.as_str(),"original":true}));
        Box::pin(async move {
            assert_eq!(std::fs::read(path).unwrap(), (0..17u8).collect::<Vec<_>>());
            if self.mode == "fail" {
                return Err(Error::Input("metadata failure"));
            }
            Ok(Thumbnail {
                jpeg: Some(vec![9, 8]),
                dimensions: Some((320, 200)),
            })
        })
    }
    fn duration(&self, path: PathBuf) -> BoxFuture<'_, Result<Option<u32>, Error>> {
        self.calls
            .lock()
            .unwrap()
            .push(serde_json::json!({"kind":"duration","original":true}));
        Box::pin(async move {
            assert!(path.exists());
            if self.mode == "fail" {
                return Err(Error::Input("metadata failure"));
            }
            Ok(Some(3))
        })
    }
    fn audio_mimetype(&self, path: PathBuf) -> BoxFuture<'_, Result<Option<String>, Error>> {
        self.calls
            .lock()
            .unwrap()
            .push(serde_json::json!({"kind":"mimetype","original":true}));
        Box::pin(async move {
            assert!(path.exists());
            match self.mode.as_str() {
                "fail" | "mime-fail" => Err(Error::Input("mimetype failure")),
                "mime-none" => Ok(None),
                _ => Ok(Some("audio/mpeg".into())),
            }
        })
    }
    fn video_metadata(&self, path: PathBuf) -> BoxFuture<'_, Result<Option<VideoMetadata>, Error>> {
        self.calls
            .lock()
            .unwrap()
            .push(serde_json::json!({"kind":"video","original":true}));
        Box::pin(async move {
            assert!(path.exists());
            if self.mode == "fail" {
                return Err(Error::Input("metadata failure"));
            }
            Ok(Some(VideoMetadata {
                seconds: Some(4),
                size: Some((640, 360)),
            }))
        })
    }
    fn waveform(&self, path: Option<PathBuf>) -> BoxFuture<'_, Result<Option<Vec<u8>>, Error>> {
        self.calls
            .lock()
            .unwrap()
            .push(serde_json::json!({"kind":"waveform","original":path.is_some()}));
        Box::pin(async { Ok(Some(vec![1, 2, 3])) })
    }
    fn now_ms(&self) -> Result<i64, Error> {
        Ok(self.now_ms)
    }
    fn media_key(&self) -> Result<[u8; 32], Error> {
        Ok(std::array::from_fn(|i| i as u8))
    }
    fn cache_get(&self, key: String) -> BoxFuture<'_, Result<Option<Vec<u8>>, Error>> {
        Box::pin(async move { Ok(self.cache.lock().unwrap().get(&key).cloned()) })
    }
    fn cache_set(&self, key: String, value: Vec<u8>) -> BoxFuture<'_, Result<(), Error>> {
        Box::pin(async move {
            self.cache.lock().unwrap().insert(key, value);
            Ok(())
        })
    }
}
#[derive(Clone, Default)]
struct Uploader {
    calls: Arc<Mutex<Vec<Value>>>,
    paths: Arc<Mutex<Vec<PathBuf>>>,
    fail: bool,
}
impl MediaUploader for Uploader {
    fn upload_media<'a>(
        &'a self,
        path: PathBuf,
        kind: MediaType,
        hash: String,
        options: UploadOptions,
    ) -> BoxFuture<'a, Result<UploadResponse, Error>> {
        Box::pin(async move {
            self.paths.lock().unwrap().push(path.clone());
            let bytes = std::fs::read(&path).unwrap();
            let hex: String = bytes.iter().map(|b| format!("{b:02x}")).collect();
            let mut call =
                serde_json::json!({"mediaType":kind.as_str(),"fileEncSha256B64":hash,"bytes":hex});
            if let Some(timeout) = options.timeout {
                call["timeoutMs"] = serde_json::json!(timeout.as_millis());
            }
            self.calls.lock().unwrap().push(call);
            if self.fail {
                return Err(Error::UploadFailed);
            }
            Ok(UploadResponse {
                url: Some("https://media.example/file".into()),
                direct_path: Some("/media/file".into()),
                ..Default::default()
            })
        })
    }
}
#[tokio::test]
async fn five_media_types_newsletters_defaults_overrides_and_metadata_match_upstream() {
    let http = HttpClient::new().unwrap();
    for case in fixture()
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c.get("cache").is_none())
    {
        let hooks = Hooks::new(case["mode"].as_str().unwrap());
        let uploader = Uploader::default();
        let request = Request {
            input: Input::bytes((0..17u8).collect::<Vec<_>>()),
            payload: payload(
                case["type"].as_str().unwrap(),
                proto::Message::decode(hex(&case["template"]).as_slice()).unwrap(),
            ),
            video_note: case["fields"]["ptv"].as_bool() == Some(true),
        };
        let options = PrepareOptions {
            destination: Some(
                if case["newsletter"].as_bool().unwrap() {
                    "channel@newsletter"
                } else {
                    "200@s.whatsapp.net"
                }
                .into(),
            ),
            background_color: Some(match case.get("backgroundColor") {
                Some(Value::String(s)) => generation::Color::Hex(s.clone()),
                Some(value) => generation::Color::Number(value.as_f64().unwrap()),
                None => generation::Color::Hex("#123456".into()),
            }),
            upload: UploadOptions {
                timeout: Some(std::time::Duration::from_millis(500)),
                ..Default::default()
            },
            ..Default::default()
        };
        let actual = prepare(&request, &options, &http, &uploader, &hooks)
            .await
            .unwrap();
        assert_eq!(actual.encode_to_vec(), hex(&case["output"]), "{case}");
        assert_eq!(
            *hooks.calls.lock().unwrap(),
            case["calls"].as_array().unwrap().clone(),
            "{case}"
        );
        assert_eq!(
            *uploader.calls.lock().unwrap(),
            case["uploads"].as_array().unwrap().clone(),
            "{case}"
        );
        for path in uploader.paths.lock().unwrap().iter() {
            assert!(!path.exists());
        }
    }
}
#[tokio::test]
async fn url_cache_reuses_upload_and_overlays_content_in_source_order() {
    let http = HttpClient::new().unwrap();
    for case in fixture()
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["cache"] == true)
    {
        let hooks = Hooks::new("ok");
        let uploader = Uploader::default();
        // Seed exactly the first generated payload: the input URL is the source cache identity.
        let first = hex(&case["outputs"][0]);
        hooks.cache.lock().unwrap().insert(
            format!(
                "{}:https://input.example/file",
                case["type"].as_str().unwrap()
            ),
            first,
        );
        let mut template = proto::Message::default();
        let mut p = payload(case["type"].as_str().unwrap(), template.clone());
        let context = Some(Box::new(proto::ContextInfo {
            expiration: Some(7),
            ..Default::default()
        }));
        match &mut p {
            Payload::Image(m) => {
                m.caption = Some("second".into());
                m.mimetype = Some("custom/type".into());
                m.context_info = context;
            }
            Payload::Video(m) => {
                m.caption = Some("second".into());
                m.mimetype = Some("custom/type".into());
                m.seconds = Some(0);
                m.context_info = context;
            }
            Payload::Audio(m) => {
                m.caption = Some("second".into());
                m.mimetype = Some("custom/type".into());
                m.seconds = Some(0);
                m.context_info = context;
            }
            Payload::Document(m) => {
                m.caption = Some("second".into());
                m.mimetype = Some("custom/type".into());
                m.context_info = context;
            }
            Payload::Sticker(m) => {
                m.mimetype = Some("custom/type".into());
                m.context_info = context;
            }
        }
        let request = Request {
            input: Input::Url("https://input.example/file".into()),
            payload: p,
            video_note: true,
        };
        template = prepare(
            &request,
            &PrepareOptions {
                cache: true,
                ..Default::default()
            },
            &http,
            &uploader,
            &hooks,
        )
        .await
        .unwrap();
        assert_eq!(template.encode_to_vec(), hex(&case["outputs"][1]), "{case}");
        assert!(uploader.calls.lock().unwrap().is_empty());
        assert!(hooks.calls.lock().unwrap().is_empty());
    }
}
#[tokio::test]
async fn audio_types_read_from_the_file_are_cached_apart_from_ones_the_caller_set() {
    let http = HttpClient::new().unwrap();
    let cases: Vec<_> = fixture()
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["cache"] == "detected")
        .cloned()
        .collect();
    assert_eq!(cases.len(), 4);
    // The same bytes upstream's run uploads, from a file standing in for its URL.
    let temp = tempfile::tempdir().unwrap();
    let file = temp.path().join("input");
    std::fs::write(&file, (0..17u8).collect::<Vec<_>>()).unwrap();
    let url = file.to_str().unwrap().to_owned();
    for case in cases {
        let hooks = Hooks::new("ok");
        let uploader = Uploader::default();
        for (fields, expected) in case["sequence"]
            .as_array()
            .unwrap()
            .iter()
            .zip(case["outputs"].as_array().unwrap())
        {
            let request = Request {
                input: Input::Url(url.clone()),
                payload: Payload::Audio(Box::new(proto::message::AudioMessage {
                    mimetype: fields["mimetype"].as_str().map(Into::into),
                    ptt: fields["ptt"].as_bool(),
                    ..Default::default()
                })),
                video_note: false,
            };
            let options = PrepareOptions {
                cache: true,
                ..Default::default()
            };
            let output = prepare(&request, &options, &http, &uploader, &hooks)
                .await
                .unwrap();
            assert_eq!(output.encode_to_vec(), hex(expected), "{case}");
        }
        let mut keys: Vec<_> = hooks
            .cache
            .lock()
            .unwrap()
            .keys()
            .map(|key| key.replace(&url, "https://input.example/file"))
            .collect();
        let mut expected: Vec<String> = serde_json::from_value(case["keys"].clone()).unwrap();
        keys.sort();
        expected.sort();
        assert_eq!(keys, expected, "{case}");
        assert_eq!(
            *hooks.calls.lock().unwrap(),
            case["calls"].as_array().unwrap().clone(),
            "{case}"
        );
        assert_eq!(
            uploader.calls.lock().unwrap().len(),
            case["uploads"].as_array().unwrap().len(),
            "{case}"
        );
    }
}
#[tokio::test]
async fn a_cached_voice_note_gets_the_color_of_the_current_send() {
    let http = HttpClient::new().unwrap();
    let cases: Vec<_> = fixture()
        .as_array()
        .unwrap()
        .iter()
        .filter(|c| c["cache"] == "voice")
        .cloned()
        .collect();
    assert_eq!(cases.len(), 5);
    for case in cases {
        let hooks = Hooks::new("ok");
        let uploader = Uploader::default();
        hooks.cache.lock().unwrap().insert(
            "audio:https://input.example/file".into(),
            hex(&case["outputs"][0]),
        );
        let request = Request {
            input: Input::Url("https://input.example/file".into()),
            payload: Payload::Audio(Box::new(proto::message::AudioMessage {
                ptt: Some(true),
                ..Default::default()
            })),
            video_note: false,
        };
        let output = prepare(
            &request,
            &PrepareOptions {
                cache: true,
                background_color: match &case["backgroundColor"] {
                    Value::Null => None,
                    Value::String(s) => Some(generation::Color::Hex(s.clone())),
                    v => Some(generation::Color::Number(v.as_f64().unwrap())),
                },
                ..Default::default()
            },
            &http,
            &uploader,
            &hooks,
        )
        .await
        .unwrap();
        assert_eq!(output.encode_to_vec(), hex(&case["outputs"][1]), "{case}");
        assert!(uploader.calls.lock().unwrap().is_empty());
    }
}
#[tokio::test]
async fn input_files_data_uris_streams_upload_failures_and_key_override_work() {
    let http = HttpClient::new().unwrap();
    let hooks = Hooks::new("ok");
    let temp = tempfile::tempdir().unwrap();
    let path = temp.path().join("plain");
    std::fs::write(&path, (0..17u8).collect::<Vec<_>>()).unwrap();
    let payload = Payload::Document(Box::default());
    for input in [
        Input::File(path),
        Input::Url("data:application/test;base64,AAECAwQFBgcICQoLDA0ODxA=".into()),
        Input::Reader(MediaReader::new(std::io::Cursor::new(
            (0..17u8).collect::<Vec<_>>(),
        ))),
    ] {
        let uploader = Uploader::default();
        let request = Request {
            input,
            payload: payload.clone(),
            video_note: false,
        };
        let options = PrepareOptions {
            media_type_override: Some(MediaType::History),
            ..Default::default()
        };
        let m = prepare(&request, &options, &http, &uploader, &hooks)
            .await
            .unwrap();
        let upload = hex(&uploader.calls.lock().unwrap()[0]["bytes"]);
        assert_eq!(
            decrypt_verified(
                &upload,
                &Keys::derive(
                    &std::array::from_fn::<_, 32, _>(|i| i as u8),
                    MediaType::History
                )
                .unwrap()
            )
            .unwrap(),
            (0..17u8).collect::<Vec<_>>()
        );
        assert_eq!(m.document_message.unwrap().file_length, Some(17));
    }
    let uploader = Uploader {
        fail: true,
        ..Default::default()
    };
    let request = Request {
        input: Input::bytes((0..17u8).collect::<Vec<_>>()),
        payload,
        video_note: false,
    };
    assert!(
        prepare(&request, &Default::default(), &http, &uploader, &hooks)
            .await
            .is_err()
    );
    assert!(uploader.paths.lock().unwrap().iter().all(|p| !p.exists()));
    let reader = MediaReader::new(std::io::Cursor::new(vec![1]));
    let request = Request {
        input: Input::Reader(reader),
        ..request
    };
    let uploader = Uploader::default();
    prepare(&request, &Default::default(), &http, &uploader, &hooks)
        .await
        .unwrap();
    assert!(
        prepare(&request, &Default::default(), &http, &uploader, &hooks)
            .await
            .is_err()
    );
}
struct Generation {
    http: HttpClient,
    hooks: Hooks,
    uploader: Uploader,
    newsletter: bool,
}
impl generation::ContentHooks for Generation {
    fn message_secret(&self) -> Result<Vec<u8>, generation::Error> {
        Ok(vec![7; 32])
    }
    fn now_ms(&self) -> Result<i64, generation::Error> {
        Ok(1700000000123)
    }
    fn prepare_media<'a>(
        &'a self,
        request: &'a Request,
        options: &'a PrepareOptions,
    ) -> generation::HookFuture<'a, proto::Message> {
        Box::pin(async move {
            let mut options = options.clone();
            options.destination = Some(
                if self.newsletter {
                    "channel@newsletter"
                } else {
                    "200@s.whatsapp.net"
                }
                .into(),
            );
            Ok(prepare(request, &options, &self.http, &self.uploader, &self.hooks).await?)
        })
    }
}
#[tokio::test]
async fn video_notes_products_and_modifiers_match_original_high_level_generation() {
    let cases: Value = serde_json::from_str(include_str!("fixtures/media_content.json")).unwrap();
    for case in cases.as_array().unwrap() {
        let hooks = Generation {
            http: HttpClient::new().unwrap(),
            hooks: Hooks::new("ok"),
            uploader: Uploader::default(),
            newsletter: case["newsletter"].as_bool().unwrap(),
        };
        let input = Input::bytes((0..17u8).collect::<Vec<_>>());
        let content = if case["kind"] == "ptv" {
            generation::Content::video_note(input)
        } else {
            generation::Content::Product {
                image: input,
                template: proto::Message::decode(hex(&case["template"]).as_slice())
                    .unwrap()
                    .product_message
                    .unwrap(),
            }
        };
        let modifier = &case["modifier"];
        let modifiers = generation::Modifiers {
            view_once: modifier["viewOnce"] == true,
            mentions: modifier["mentions"]
                .as_array()
                .map(|a| a.iter().map(|s| s.as_str().unwrap().to_owned()).collect())
                .unwrap_or_default(),
            mention_all: modifier["mentionAll"] == true,
            edit: modifier.get("edit").map(|k| proto::MessageKey {
                id: k["id"].as_str().map(str::to_owned),
                remote_jid: k["remoteJid"].as_str().map(str::to_owned),
                from_me: k["fromMe"].as_bool(),
                participant: None,
            }),
            ..Default::default()
        };
        let message = generation::content(&content, &modifiers, &Default::default(), &hooks)
            .await
            .unwrap();
        assert_eq!(message.encode_to_vec(), hex(&case["output"]), "{case}");
        assert_eq!(
            *hooks.hooks.calls.lock().unwrap(),
            case["calls"].as_array().unwrap().clone()
        );
        assert_eq!(
            *hooks.uploader.calls.lock().unwrap(),
            case["uploads"].as_array().unwrap().clone()
        );
    }
}
#[tokio::test]
async fn cache_population_corrupt_entries_and_video_note_type_mismatch_are_handled() {
    let hooks = Hooks::new("ok");
    let http = HttpClient::new().unwrap();
    let uploader = Uploader::default();
    let url = "data:;base64,AAECAwQFBgcICQoLDA0ODxA=";
    let request = Request {
        input: Input::Url(url.into()),
        payload: Payload::Document(Box::default()),
        video_note: false,
    };
    let options = PrepareOptions {
        cache: true,
        ..Default::default()
    };
    let first = prepare(&request, &options, &http, &uploader, &hooks)
        .await
        .unwrap();
    let failed = Uploader {
        fail: true,
        ..Default::default()
    };
    let mut request = request;
    request.payload = Payload::Document(Box::new(proto::message::DocumentMessage {
        caption: Some("cached caption".into()),
        ..Default::default()
    }));
    let second = prepare(&request, &options, &http, &failed, &hooks)
        .await
        .unwrap();
    assert_eq!(
        first.document_message.as_ref().unwrap().media_key,
        second.document_message.as_ref().unwrap().media_key
    );
    assert_eq!(
        second.document_message.unwrap().caption.as_deref(),
        Some("cached caption")
    );
    assert!(failed.calls.lock().unwrap().is_empty());
    assert_eq!(uploader.calls.lock().unwrap().len(), 1);
    hooks
        .cache
        .lock()
        .unwrap()
        .insert(format!("document:{url}"), vec![0xff]);
    // An unreadable entry is uploaded again (upstream #3327), not an error.
    prepare(&request, &options, &http, &uploader, &hooks)
        .await
        .unwrap();
    assert_eq!(uploader.calls.lock().unwrap().len(), 2);
    let video = Request {
        input: Input::Url(url.into()),
        payload: Payload::Video(Box::default()),
        video_note: true,
    };
    prepare(&video, &options, &http, &uploader, &hooks)
        .await
        .unwrap();
    assert!(
        prepare(&video, &options, &http, &uploader, &hooks)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn explicit_nulls_and_empty_lists_match_every_upstream_media_field() {
    let cases: Value =
        serde_json::from_str(include_str!("fixtures/media_field_clearing.json")).unwrap();
    let http = HttpClient::new().unwrap();
    for case in cases.as_array().unwrap() {
        let cached = case["cache"] == true;
        let mut hooks = Hooks::new(case["mode"].as_str().unwrap_or("ok"));
        if cached {
            // The seeded entries were uploaded at 7 s (their mediaKeyTimestamp),
            // so the cached rows run at that time.
            hooks.now_ms = 7_000;
        }
        let uploader = Uploader::default();
        let kind = case["type"].as_str().unwrap();
        if cached {
            // Audio without a type is cached under its own key (upstream 7.3.0).
            let prefix = if kind == "audio" {
                "audio-detected"
            } else {
                kind
            };
            hooks.cache.lock().unwrap().insert(
                format!("{prefix}:https://input.example/file"),
                hex(&case["outputs"][0]),
            );
        }
        let request = Request {
            input: if cached {
                Input::Url("https://input.example/file".into())
            } else {
                Input::bytes((0..17u8).collect::<Vec<_>>())
            },
            payload: payload(
                kind,
                proto::Message::decode(hex(&case["template"]).as_slice()).unwrap(),
            ),
            video_note: false,
        };
        let options = PrepareOptions {
            cache: cached,
            clear_fields: serde_json::from_value(case["clearFields"].clone()).unwrap(),
            destination: Some(
                if case["newsletter"] == true {
                    "channel@newsletter"
                } else {
                    "200@s.whatsapp.net"
                }
                .into(),
            ),
            background_color: Some(generation::Color::Hex("#123456".into())),
            upload: UploadOptions {
                timeout: Some(std::time::Duration::from_millis(500)),
                ..Default::default()
            },
            ..Default::default()
        };
        let actual = prepare(&request, &options, &http, &uploader, &hooks)
            .await
            .unwrap();
        let expected = if cached {
            &case["outputs"][1]
        } else {
            &case["output"]
        };
        assert_eq!(actual.encode_to_vec(), hex(expected), "{case}");
        if cached {
            assert!(hooks.calls.lock().unwrap().is_empty());
            assert!(uploader.calls.lock().unwrap().is_empty());
        } else {
            assert_eq!(
                *hooks.calls.lock().unwrap(),
                case["calls"].as_array().unwrap().clone(),
                "{case}"
            );
            assert_eq!(
                *uploader.calls.lock().unwrap(),
                case["uploads"].as_array().unwrap().clone(),
                "{case}"
            );
        }
        for path in uploader.paths.lock().unwrap().iter() {
            assert!(!path.exists());
        }
    }
}

#[tokio::test]
async fn invalid_clear_fields_fail_before_external_work_and_clears_override_templates() {
    let hooks = Hooks::new("ok");
    let uploader = Uploader::default();
    let http = HttpClient::new().unwrap();
    let request = Request {
        input: Input::Reader(MediaReader::new(std::io::Cursor::new(vec![1, 2, 3]))),
        payload: Payload::Document(Box::new(proto::message::DocumentMessage {
            url: Some("overridden".into()),
            file_name: Some("overridden".into()),
            ..Default::default()
        })),
        video_note: false,
    };
    let mut options = PrepareOptions {
        clear_fields: vec![MediaField::Seconds],
        ..Default::default()
    };
    assert!(matches!(
        prepare(&request, &options, &http, &uploader, &hooks).await,
        Err(Error::Input("clear field does not belong to media type"))
    ));
    assert!(hooks.calls.lock().unwrap().is_empty());
    assert!(uploader.calls.lock().unwrap().is_empty());
    // The reader was not consumed by validation failure.
    options.clear_fields = vec![MediaField::Url, MediaField::FileName];
    let output = prepare(&request, &options, &http, &uploader, &hooks)
        .await
        .unwrap()
        .document_message
        .unwrap();
    assert_eq!(output.url, None);
    assert_eq!(output.file_name.as_deref(), Some("file"));
}
#[tokio::test]
async fn remote_inputs_larger_than_the_configured_limit_fail_before_upload() {
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}/file", listener.local_addr().unwrap());
    let server = tokio::spawn(async move {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = vec![0; 2048];
            let _ = stream.read(&mut request).await.unwrap();
            let body = [7u8; 1000];
            let head = format!(
                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            stream.write_all(head.as_bytes()).await.unwrap();
            stream.write_all(&body).await.unwrap();
            let _ = stream.shutdown().await;
        }
    });
    let hooks = Hooks::new("ok");
    let http = HttpClient::new().unwrap();
    let request = Request {
        input: Input::Url(url),
        payload: Payload::Document(Box::default()),
        video_note: false,
    };
    let attempt = |limit: Option<u64>| {
        let (request, http, hooks) = (&request, &http, &hooks);
        async move {
            let uploader = Uploader::default();
            let options = PrepareOptions {
                max_content_length: limit,
                ..Default::default()
            };
            let result = prepare(request, &options, http, &uploader, hooks).await;
            let uploads = uploader.calls.lock().unwrap().len();
            (result, uploads)
        }
    };
    let (result, uploads) = attempt(Some(999)).await;
    assert!(
        result
            .unwrap_err()
            .to_string()
            .contains("content length exceeded when encrypting \"remote\"")
    );
    assert_eq!(uploads, 0);
    for limit in [Some(1000), Some(0), None] {
        let (result, uploads) = attempt(limit).await;
        assert_eq!(
            result.unwrap().document_message.unwrap().file_length,
            Some(1000)
        );
        assert_eq!(uploads, 1);
    }
    // Inputs that are not fetched over HTTP are never limited.
    let local = Request {
        input: Input::bytes(vec![1u8; 64]),
        payload: Payload::Document(Box::default()),
        video_note: false,
    };
    let options = PrepareOptions {
        max_content_length: Some(8),
        ..Default::default()
    };
    prepare(&local, &options, &http, &Uploader::default(), &hooks)
        .await
        .unwrap();
    server.abort();
}
#[tokio::test]
async fn a_media_cache_store_replaces_the_cache_hooks_without_the_cache_flag() {
    use baileys_rs::cache::{Cache, CacheStore, MemoryStore};
    let hooks = Hooks::new("ok");
    let http = HttpClient::new().unwrap();
    let store = std::sync::Arc::new(MemoryStore::<Vec<u8>>::new(std::time::Duration::from_secs(
        60,
    )));
    let request = Request {
        input: Input::Url("data:;base64,AAECAwQFBgcICQoLDA0ODxA=".into()),
        payload: Payload::Document(Box::default()),
        video_note: false,
    };
    let options = PrepareOptions {
        media_cache: Some(Cache::from_arc(store.clone())),
        ..Default::default()
    };
    let first = prepare(&request, &options, &http, &Uploader::default(), &hooks)
        .await
        .unwrap();
    let key = "document:data:;base64,AAECAwQFBgcICQoLDA0ODxA=";
    assert_eq!(store.get(key).await.unwrap(), first.encode_to_vec());
    // The second preparation is served from the store; its uploader would fail.
    let failing = Uploader {
        fail: true,
        ..Default::default()
    };
    let second = prepare(&request, &options, &http, &failing, &hooks)
        .await
        .unwrap();
    assert_eq!(
        first.document_message.unwrap().media_key,
        second.document_message.unwrap().media_key
    );
    assert!(
        !hooks
            .calls
            .lock()
            .unwrap()
            .iter()
            .any(|call| call.to_string().contains("cache"))
    );
}
#[tokio::test]
async fn a_documents_preview_fields_reach_the_sent_message() {
    // The JSON the connector's send_media builds (the fields of Baileys#2941).
    let json = serde_json::json!({
        "document": {"type": "Buffer", "data": "AQID"},
        "mimetype": "application/pdf",
        "fileName": "report.pdf",
        "jpegThumbnail": "/9j/",
        "pageCount": 2,
    });
    let (content, _) = baileys_rs::messages::generation::content_from_json(&json).unwrap();
    let baileys_rs::messages::generation::Content::Media(request) = content else {
        panic!("not media");
    };
    let message = prepare(
        &request,
        &PrepareOptions::default(),
        &HttpClient::new().unwrap(),
        &Uploader::default(),
        &Hooks::new("ok"),
    )
    .await
    .unwrap()
    .document_message
    .unwrap();
    assert_eq!(message.jpeg_thumbnail, Some(vec![0xff, 0xd8, 0xff]));
    assert_eq!(message.page_count, Some(2));
    assert_eq!(message.file_name.as_deref(), Some("report.pdf"));
}

fn small_batch() -> Value {
    serde_json::from_str(include_str!("fixtures/small_batch.json")).unwrap()
}
/// The deterministic input of the sidecar fixture.
fn sidecar_input(length: usize) -> Vec<u8> {
    (0..length).map(|i| ((i * 31 + 7) & 255) as u8).collect()
}

/// The streaming sidecar (upstream 7.3.0, 1317da6d) against 7.3.1's
/// encryptedStream with the same media keys
/// (`scripts/generate-small-batch-fixtures.mjs`): one 10-byte entry per
/// 64 KiB slice of `iv || ciphertext || mac` plus 16 bytes, and one for the
/// rest; none for images, documents and stickers.
#[test]
fn streaming_sidecars_match_upstream_7_3_1() {
    let cases = small_batch()["sidecar"].as_array().unwrap().clone();
    assert_eq!(cases.len(), 15);
    for case in cases {
        let kind: MediaType = case["type"].as_str().unwrap().parse().unwrap();
        let length = case["length"].as_u64().unwrap() as usize;
        let key: [u8; 32] = hex(&case["mediaKey"]).try_into().unwrap();
        let file = EncryptedFile::encrypt_with_sidecar(
            std::io::Cursor::new(sidecar_input(length)),
            kind,
            key,
            false,
        )
        .unwrap();
        let to_hex = |b: &[u8]| b.iter().map(|b| format!("{b:02x}")).collect::<String>();
        assert_eq!(
            serde_json::json!(file.metadata.streaming_sidecar.as_deref().map(to_hex)),
            case["streamingSidecar"],
            "{case}"
        );
        assert_eq!(
            to_hex(&file.metadata.file_enc_sha256),
            case["fileEncSha256"].as_str().unwrap()
        );
        assert_eq!(
            std::fs::metadata(file.encrypted.path()).unwrap().len(),
            case["encryptedLength"].as_u64().unwrap()
        );
        // Without the sidecar the encryption is the same.
        let plain = EncryptedFile::encrypt_with(
            std::io::Cursor::new(sidecar_input(length)),
            kind,
            key,
            false,
        )
        .unwrap();
        assert_eq!(plain.metadata.streaming_sidecar, None);
        assert_eq!(
            plain.metadata.file_enc_sha256,
            file.metadata.file_enc_sha256
        );
    }
}

/// Upstream master #3637 (768bb81062): a video or audio file whose `mdat` box
/// comes before `moov` gets no streaming sidecar, against upstream's own
/// `createStreamableCheck` fed in several chunk sizes
/// (`scripts/generate-streamable-fixtures.mjs`, at b3c2d0c5).
#[test]
fn streaming_sidecar_only_for_files_that_play_while_downloading() {
    let fixture: Value = serde_json::from_str(include_str!("fixtures/streamable.json")).unwrap();
    let cases = fixture["cases"].as_array().unwrap();
    assert_eq!(cases.len(), 90);
    for case in cases {
        let data = hex(&case["data"]);
        let chunk = case["chunk"].as_u64().unwrap() as usize;
        let mut check = baileys_rs::media::StreamableCheck::new();
        for part in data.chunks(chunk) {
            check.update(part);
        }
        assert_eq!(
            check.is_streamable(),
            case["streamable"].as_bool().unwrap(),
            "{case}"
        );
        if chunk != 1 {
            continue;
        }
        for kind in [MediaType::Video, MediaType::Audio] {
            let file = EncryptedFile::encrypt_with_sidecar(
                std::io::Cursor::new(data.clone()),
                kind,
                [5; 32],
                false,
            )
            .unwrap();
            assert_eq!(
                file.metadata.streaming_sidecar.is_some(),
                case["streamable"].as_bool().unwrap(),
                "{case}"
            );
        }
    }
}

/// Upstream 7.3.0 drops a sidecar the caller set (and its clear) and puts the
/// computed one on video and audio; a cached upload keeps the sidecar it was
/// stored with. Off (the default), the caller's sidecar goes out unchanged
/// and none is computed.
#[tokio::test]
async fn streaming_sidecar_switch_replaces_the_callers_and_keeps_a_cached_one() {
    let http = HttpClient::new().unwrap();
    let input: Vec<u8> = (0..17u8).collect();
    let computed = |kind| {
        EncryptedFile::encrypt_with_sidecar(
            std::io::Cursor::new(input.clone()),
            kind,
            std::array::from_fn(|i| i as u8),
            false,
        )
        .unwrap()
        .metadata
        .streaming_sidecar
    };
    let sidecar_of = |message: &proto::Message| {
        message
            .video_message
            .as_ref()
            .map(|m| m.streaming_sidecar.clone())
            .or_else(|| {
                message
                    .audio_message
                    .as_ref()
                    .map(|m| m.streaming_sidecar.clone())
            })
            .flatten()
    };
    for (kind, on, clear, expected) in [
        ("video", false, false, Some(vec![7, 7, 7])),
        ("video", false, true, None),
        ("video", true, false, computed(MediaType::Video)),
        ("video", true, true, computed(MediaType::Video)),
        ("audio", true, false, computed(MediaType::Audio)),
        ("audio", false, false, Some(vec![7, 7, 7])),
    ] {
        let mut p = payload(kind, proto::Message::default());
        match &mut p {
            Payload::Video(m) => m.streaming_sidecar = Some(vec![7, 7, 7]),
            Payload::Audio(m) => {
                m.streaming_sidecar = Some(vec![7, 7, 7]);
                m.mimetype = Some("audio/ogg".into());
            }
            _ => unreachable!(),
        }
        let request = Request {
            input: Input::Bytes(input.clone().into()),
            payload: p,
            video_note: false,
        };
        let options = PrepareOptions {
            streaming_sidecar: on,
            clear_fields: if clear {
                vec![MediaField::StreamingSidecar]
            } else {
                vec![]
            },
            ..Default::default()
        };
        let message = prepare(
            &request,
            &options,
            &http,
            &Uploader::default(),
            &Hooks::new("ok"),
        )
        .await
        .unwrap();
        assert_eq!(
            sidecar_of(&message),
            expected,
            "{kind} on={on} clear={clear}"
        );
    }
    // Documents carry none, with or without the switch.
    let request = Request {
        input: Input::Bytes(input.clone().into()),
        payload: payload("document", proto::Message::default()),
        video_note: false,
    };
    let options = PrepareOptions {
        streaming_sidecar: true,
        ..Default::default()
    };
    let uploader = Uploader::default();
    prepare(&request, &options, &http, &uploader, &Hooks::new("ok"))
        .await
        .unwrap();
    assert_eq!(uploader.calls.lock().unwrap().len(), 1);
    // A cache hit keeps the cached sidecar, even with a clear of it.
    for (on, clear, expected) in [
        (true, true, Some(vec![1, 2, 3])),
        (true, false, Some(vec![1, 2, 3])),
        (false, false, Some(vec![9])),
        (false, true, None),
    ] {
        let hooks = Hooks::new("ok");
        let cached = proto::Message {
            video_message: Some(Box::new(proto::message::VideoMessage {
                streaming_sidecar: Some(vec![1, 2, 3]),
                mimetype: Some("video/mp4".into()),
                // A usable entry (upstream #3327): a direct path, uploaded now.
                direct_path: Some("/cached".into()),
                media_key_timestamp: Some(1700000000),
                ..Default::default()
            })),
            ..Default::default()
        };
        hooks.cache.lock().unwrap().insert(
            "video:https://input.example/file".into(),
            cached.encode_to_vec(),
        );
        let mut p = payload("video", proto::Message::default());
        if let Payload::Video(m) = &mut p {
            m.streaming_sidecar = Some(vec![9]);
        }
        let request = Request {
            input: Input::Url("https://input.example/file".into()),
            payload: p,
            video_note: false,
        };
        let options = PrepareOptions {
            cache: true,
            streaming_sidecar: on,
            clear_fields: if clear {
                vec![MediaField::StreamingSidecar]
            } else {
                vec![]
            },
            ..Default::default()
        };
        let uploader = Uploader::default();
        let message = prepare(&request, &options, &http, &uploader, &hooks)
            .await
            .unwrap();
        assert!(uploader.calls.lock().unwrap().is_empty());
        assert_eq!(
            sidecar_of(&message),
            expected,
            "cached on={on} clear={clear}"
        );
    }
}

/// The sidecar's slicing on arbitrary input, which real ciphertext never
/// gives (its length is 10 more than a multiple of 16): as upstream's
/// `feedSidecar`, a rest of 16 bytes or fewer after the last full slice gets
/// no entry of its own, and a longer one does; fed whole or in pieces.
#[test]
fn sidecar_rest_of_sixteen_bytes_gets_no_entry() {
    use hmac::{Hmac, Mac};
    let key = [3u8; 32];
    let tag = |data: &[u8]| {
        let mut mac = <Hmac<sha2::Sha256> as Mac>::new_from_slice(&key).unwrap();
        mac.update(data);
        mac.finalize().into_bytes()[..10].to_vec()
    };
    let data: Vec<u8> = (0..65536 * 2 + 40).map(|i| (i % 251) as u8).collect();
    for (length, slices) in [
        (16, vec![]),
        (17, vec![(0, 17)]),
        (65552, vec![(0, 65552)]),
        (65553, vec![(0, 65552), (65536, 65553)]),
        (131088, vec![(0, 65552), (65536, 131088)]),
        (131089, vec![(0, 65552), (65536, 131088), (131072, 131089)]),
    ] {
        let expected: Vec<u8> = slices.iter().flat_map(|&(a, b)| tag(&data[a..b])).collect();
        for piece in [length.max(1), 7, 65536] {
            let mut sidecar = Sidecar::new(&key);
            for chunk in data[..length].chunks(piece) {
                sidecar.update(chunk);
            }
            assert_eq!(
                sidecar.finish(),
                expected,
                "length {length}, pieces of {piece}"
            );
        }
    }
}
