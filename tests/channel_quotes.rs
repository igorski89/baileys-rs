//! Quotes as upstream 7.2.3 (#3144), with `generation::Options::channel_quotes`
//! (the socket's `Config::channel_posts`).
use baileys_rs::{messages::generation, proto};

const CHANNEL: &str = "1234567890@newsletter";

fn quote(chat: &str, participant: Option<&str>) -> proto::WebMessageInfo {
    proto::WebMessageInfo {
        key: Some(proto::MessageKey {
            remote_jid: Some(chat.into()),
            from_me: Some(false),
            id: Some("QUOTED".into()),
            participant: None,
        }),
        participant: participant.map(str::to_owned),
        message: Some(proto::Message {
            conversation: Some("quoted".into()),
            ..Default::default()
        }),
        ..Default::default()
    }
}
fn quoting(channel_quotes: bool, quoted: proto::WebMessageInfo) -> generation::Options {
    generation::Options {
        user_jid: "100:7@s.whatsapp.net".into(),
        message_id: Some("ID".into()),
        timestamp_seconds: Some(1_700_000_000),
        quoted: Some(quoted),
        channel_quotes,
        ..Default::default()
    }
}
fn context(message: &proto::WebMessageInfo) -> proto::ContextInfo {
    *message
        .message
        .as_ref()
        .unwrap()
        .extended_text_message
        .as_ref()
        .unwrap()
        .context_info
        .clone()
        .unwrap()
}

/// Upstream 7.2.3 (#3144) with `channel_quotes`: plain text with a quote goes
/// as extended text, a quote of a channel post names the channel, and a
/// channel post keeps only a quote of the same channel; without it, as 7.0.2.
#[test]
fn quotes_follow_upstream_7_2_3_with_channel_quotes() {
    let text = || proto::Message {
        conversation: Some("reply".into()),
        ..Default::default()
    };
    let dm = "200@s.whatsapp.net";
    // Plain text with a quote: extended text now, an error before.
    let built = generation::from_content(dm, text(), &quoting(true, quote(dm, None))).unwrap();
    let message = built.message.as_ref().unwrap();
    assert!(message.conversation.is_none());
    assert_eq!(
        message
            .extended_text_message
            .as_ref()
            .unwrap()
            .text
            .as_deref(),
        Some("reply")
    );
    assert_eq!(context(&built).stanza_id.as_deref(), Some("QUOTED"));
    assert!(generation::from_content(dm, text(), &quoting(false, quote(dm, None))).is_err());
    let extended = || proto::Message {
        extended_text_message: Some(Box::new(proto::message::ExtendedTextMessage {
            text: Some("reply".into()),
            ..Default::default()
        })),
        ..Default::default()
    };
    // A channel post quoted elsewhere names the channel, not its participant.
    let post = quote(CHANNEL, Some("300@s.whatsapp.net"));
    let built = generation::from_content(dm, extended(), &quoting(true, post.clone())).unwrap();
    assert_eq!(context(&built).participant.as_deref(), Some(CHANNEL));
    assert_eq!(context(&built).remote_jid.as_deref(), Some(CHANNEL));
    let built = generation::from_content(dm, extended(), &quoting(false, post.clone())).unwrap();
    assert_eq!(
        context(&built).participant.as_deref(),
        Some("300@s.whatsapp.net")
    );
    // In a channel: the same channel's post is kept, with the channel as participant.
    let built =
        generation::from_content(CHANNEL, extended(), &quoting(true, post.clone())).unwrap();
    assert_eq!(context(&built).participant.as_deref(), Some(CHANNEL));
    assert!(context(&built).remote_jid.is_none());
    let built = generation::from_content(CHANNEL, extended(), &quoting(false, post)).unwrap();
    assert!(
        built
            .message
            .unwrap()
            .extended_text_message
            .unwrap()
            .context_info
            .is_none()
    );
    let other =
        generation::from_content(CHANNEL, extended(), &quoting(true, quote(dm, None))).unwrap();
    assert!(
        other
            .message
            .unwrap()
            .extended_text_message
            .unwrap()
            .context_info
            .is_none()
    );
}
