//! Add-on and bot-message secret crypto against upstream's known-answer vectors.
//!
//! `fixtures/message_secret_kat.json` is copied unchanged from Baileys v7.3.1
//! (`packages/core/test/fixtures/message-secret-kat.json`, MIT licence,
//! Copyright (c) 2026 Rajeh Taher/WhiskeySockets):
//! `git show v7.3.1:packages/core/test/fixtures/message-secret-kat.json`.
//! Upstream marks it "do not regenerate"; neither should we.
use baileys_rs::{
    crypto,
    messages::secret_crypto::{self as sc, AddonPair, BotCandidate, Error, UseCase},
    proto,
};
use prost::Message as _;
use serde_json::Value;

fn kat() -> Value {
    serde_json::from_str(include_str!("fixtures/message_secret_kat.json")).unwrap()
}
fn hex(v: &Value) -> Vec<u8> {
    let s = v.as_str().unwrap();
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}
fn s(v: &Value) -> &str {
    v.as_str().unwrap()
}
fn addon_vectors() -> Vec<Value> {
    kat()["addon"].as_array().unwrap().clone()
}
fn bot_vectors() -> Vec<Value> {
    kat()["bot"].as_array().unwrap().clone()
}
fn pair(v: &Value) -> AddonPair<'_> {
    AddonPair {
        original_sender: s(&v["originalSender"]),
        addon_sender: s(&v["addonSender"]),
    }
}
fn use_case(v: &Value) -> UseCase {
    UseCase::from_label(s(&v["useCase"])).unwrap()
}
fn bot(v: &Value) -> BotCandidate<'_> {
    BotCandidate {
        msg_id: s(&v["msgId"]),
        target_sender: s(&v["targetSender"]),
        bot_jid: s(&v["botJid"]),
    }
}

#[test]
fn use_case_labels_are_upstreams_literals() {
    let labels: Vec<_> = UseCase::ALL.iter().map(|u| u.as_str()).collect();
    assert_eq!(
        labels,
        [
            "Poll Vote",
            "Enc Reaction",
            "Enc Comment",
            "Event Response",
            "Event Edit",
            "Poll Edit",
            "Poll Add Option",
            "Message Edit"
        ]
    );
    for u in UseCase::ALL {
        assert_eq!(UseCase::from_label(u.as_str()), Some(u));
        assert_eq!(u.to_string(), u.as_str());
    }
    assert_eq!(UseCase::from_label("poll vote"), None);
}

#[test]
fn addon_vectors_match_key_aad_and_ciphertext() {
    let vectors = addon_vectors();
    assert_eq!(vectors.len(), 10);
    for v in &vectors {
        let name = s(&v["name"]);
        let secret = hex(&v["secret"]);
        let iv = hex(&v["iv"]);
        let id = s(&v["stanzaId"]);
        let u = use_case(v);
        let key = sc::derive_addon_key(
            &secret,
            id,
            pair(v).original_sender,
            pair(v).addon_sender,
            u,
        )
        .unwrap();
        assert_eq!(key.as_slice(), hex(&v["key"]), "{name} key");
        assert_eq!(
            sc::addon_aad(u, id, pair(v).addon_sender),
            hex(&v["aad"]),
            "{name} aad"
        );
        let ciphertext =
            sc::encrypt_addon(&hex(&v["plaintext"]), &secret, &iv, id, pair(v), u).unwrap();
        assert_eq!(ciphertext, hex(&v["ciphertext"]), "{name} ciphertext");
        let (plaintext, index) =
            sc::decrypt_addon(&hex(&v["ciphertext"]), &iv, &secret, id, &[pair(v)], u).unwrap();
        assert_eq!(plaintext.as_slice(), hex(&v["plaintext"]), "{name}");
        assert_eq!(index, 0);
    }
}

#[test]
fn bot_vectors_match_both_hkdf_steps_aad_ciphertext_and_envelope() {
    let vectors = bot_vectors();
    assert_eq!(vectors.len(), 2);
    for v in &vectors {
        let name = s(&v["name"]);
        let secret = hex(&v["secret"]);
        let iv = hex(&v["iv"]);
        assert_eq!(
            sc::derive_bot_secret(&secret).unwrap().as_slice(),
            hex(&v["botSecret"]),
            "{name}"
        );
        assert_eq!(
            sc::derive_bot_message_key(&secret, bot(v))
                .unwrap()
                .as_slice(),
            hex(&v["key"]),
            "{name} key"
        );
        assert_eq!(sc::bot_aad(bot(v)), hex(&v["aad"]), "{name} aad");
        let ciphertext =
            sc::encrypt_bot_message(&hex(&v["plaintext"]), &secret, &iv, bot(v)).unwrap();
        assert_eq!(ciphertext, hex(&v["ciphertext"]), "{name} ciphertext");
        let envelope = proto::MessageSecretMessage::decode(hex(&v["envelope"]).as_slice()).unwrap();
        let (plaintext, index) = sc::decrypt_bot_message(
            envelope.enc_payload.as_deref().unwrap(),
            envelope.enc_iv.as_deref().unwrap(),
            &secret,
            &[bot(v)],
        )
        .unwrap();
        assert_eq!(plaintext.as_slice(), hex(&v["plaintext"]), "{name}");
        assert_eq!(index, 0);
    }
}

#[test]
fn only_poll_vote_and_event_response_bind_aad() {
    for u in UseCase::ALL {
        let aad = sc::addon_aad(u, "ID", "1@lid");
        if matches!(u, UseCase::PollVote | UseCase::EventResponse) {
            assert_eq!(aad, b"ID\x001@lid", "{u}");
        } else {
            assert!(aad.is_empty(), "{u}");
        }
    }
    // A vector without AAD fails if decrypted with the Poll Vote style AAD, and
    // a vector with AAD fails without it.
    for v in addon_vectors() {
        let u = use_case(&v);
        let key = hex(&v["key"]);
        let iv = hex(&v["iv"]);
        let ciphertext = hex(&v["ciphertext"]);
        let bound = [
            s(&v["stanzaId"]).as_bytes(),
            b"\0",
            pair(&v).addon_sender.as_bytes(),
        ]
        .concat();
        let other = if hex(&v["aad"]).is_empty() {
            bound
        } else {
            vec![]
        };
        assert!(
            crypto::aes_decrypt_gcm(&ciphertext, &key, &iv, &other).is_err(),
            "{u}"
        );
    }
}

#[test]
fn every_ciphertext_and_tag_byte_is_authenticated() {
    for v in addon_vectors() {
        let secret = hex(&v["secret"]);
        let iv = hex(&v["iv"]);
        let ciphertext = hex(&v["ciphertext"]);
        for i in 0..ciphertext.len() {
            let mut changed = ciphertext.clone();
            changed[i] ^= 1;
            assert!(matches!(
                sc::decrypt_addon(
                    &changed,
                    &iv,
                    &secret,
                    s(&v["stanzaId"]),
                    &[pair(&v)],
                    use_case(&v)
                ),
                Err(Error::Authentication)
            ));
        }
    }
    for v in bot_vectors() {
        let mut ciphertext = hex(&v["ciphertext"]);
        *ciphertext.last_mut().unwrap() ^= 0x80;
        assert!(matches!(
            sc::decrypt_bot_message(&ciphertext, &hex(&v["iv"]), &hex(&v["secret"]), &[bot(&v)]),
            Err(Error::Authentication)
        ));
    }
}

#[test]
fn candidates_are_tried_in_order_and_report_the_first_match() {
    for v in addon_vectors() {
        let secret = hex(&v["secret"]);
        let iv = hex(&v["iv"]);
        let ciphertext = hex(&v["ciphertext"]);
        let id = s(&v["stanzaId"]);
        let right = pair(&v);
        // Some vectors (edits) have the same author on both sides, so a wrong
        // pair changes one side at a time.
        let swapped = AddonPair {
            addon_sender: "999@lid",
            ..right
        };
        let other = AddonPair {
            original_sender: "999@lid",
            ..right
        };
        let run = |candidates: &[AddonPair<'_>]| {
            sc::decrypt_addon(&ciphertext, &iv, &secret, id, candidates, use_case(&v))
                .map(|(p, i)| (p.to_vec(), i))
        };
        let plaintext = hex(&v["plaintext"]);
        assert_eq!(run(&[right]).unwrap(), (plaintext.clone(), 0));
        assert_eq!(run(&[swapped, right]).unwrap(), (plaintext.clone(), 1));
        assert_eq!(run(&[right, swapped]).unwrap(), (plaintext.clone(), 0));
        assert_eq!(run(&[right, right]).unwrap(), (plaintext.clone(), 0));
        assert_eq!(
            run(&[swapped, other, right]).unwrap(),
            (plaintext.clone(), 2)
        );
        assert!(matches!(run(&[swapped]), Err(Error::Authentication)));
        assert!(matches!(run(&[other]), Err(Error::Authentication)));
        assert!(matches!(run(&[]), Err(Error::NoCandidates)));
    }
    let vectors = bot_vectors();
    let (a, b) = (&vectors[0], &vectors[1]);
    let run = |candidates: &[BotCandidate<'_>]| {
        sc::decrypt_bot_message(
            &hex(&b["ciphertext"]),
            &hex(&b["iv"]),
            &hex(&b["secret"]),
            candidates,
        )
        .map(|(p, i)| (p.to_vec(), i))
    };
    let plaintext = hex(&b["plaintext"]);
    assert_eq!(run(&[bot(a), bot(b)]).unwrap(), (plaintext.clone(), 1));
    assert_eq!(run(&[bot(b), bot(a)]).unwrap(), (plaintext.clone(), 0));
    assert_eq!(run(&[bot(b), bot(b)]).unwrap(), (plaintext, 0));
    assert!(matches!(run(&[bot(a)]), Err(Error::Authentication)));
    assert!(matches!(run(&[]), Err(Error::NoCandidates)));
}

/// A raw add-on ciphertext with any secret and IV, built without the checks.
fn raw_addon(v: &Value, secret: &[u8], iv: &[u8]) -> Vec<u8> {
    let info = [
        s(&v["stanzaId"]),
        s(&v["originalSender"]),
        s(&v["addonSender"]),
        s(&v["useCase"]),
    ]
    .concat();
    let key = crypto::hkdf(secret, 32, Some(&[0; 32]), info.as_bytes()).unwrap();
    crypto::aes_encrypt_gcm(&hex(&v["plaintext"]), &key, iv, &hex(&v["aad"])).unwrap()
}

#[test]
fn secret_iv_and_payload_lengths_are_enforced() {
    let v = &addon_vectors()[0];
    let secret = hex(&v["secret"]);
    let iv = hex(&v["iv"]);
    let ciphertext = hex(&v["ciphertext"]);
    let id = s(&v["stanzaId"]);
    let u = use_case(v);
    let p = pair(v);
    // The raw construction is the same as the checked one for a good secret.
    assert_eq!(raw_addon(v, &secret, &iv), ciphertext);
    for length in [0, 1, 16, 31, 33, 64] {
        let short: Vec<u8> = (0..length).map(|i| i as u8).collect();
        let sealed = raw_addon(v, &short, &iv);
        assert!(matches!(
            sc::decrypt_addon(&sealed, &iv, &short, id, &[p], u),
            Err(Error::SecretLength(l)) if l == length
        ));
        assert!(matches!(
            sc::derive_addon_key(&short, id, p.original_sender, p.addon_sender, u),
            Err(Error::SecretLength(_))
        ));
        assert!(matches!(
            sc::encrypt_addon(b"x", &short, &iv, id, p, u),
            Err(Error::SecretLength(_))
        ));
        assert!(matches!(
            sc::derive_bot_secret(&short),
            Err(Error::SecretLength(_))
        ));
        assert!(matches!(
            sc::derive_bot_message_key(&short, bot(&bot_vectors()[0])),
            Err(Error::SecretLength(_))
        ));
        let b = &bot_vectors()[0];
        assert!(matches!(
            sc::decrypt_bot_message(&hex(&b["ciphertext"]), &hex(&b["iv"]), &short, &[bot(b)]),
            Err(Error::SecretLength(_))
        ));
        assert!(matches!(
            sc::encrypt_bot_message(b"x", &short, &hex(&b["iv"]), bot(b)),
            Err(Error::SecretLength(_))
        ));
    }
    for length in [0, 11, 13, 16] {
        let wrong = vec![7; length];
        assert!(matches!(
            sc::decrypt_addon(&ciphertext, &wrong, &secret, id, &[p], u),
            Err(Error::IvLength(l)) if l == length
        ));
        assert!(matches!(
            sc::encrypt_addon(b"x", &secret, &wrong, id, p, u),
            Err(Error::IvLength(_))
        ));
        let b = &bot_vectors()[0];
        assert!(matches!(
            sc::decrypt_bot_message(&hex(&b["ciphertext"]), &wrong, &secret, &[bot(b)]),
            Err(Error::IvLength(_))
        ));
        assert!(matches!(
            sc::encrypt_bot_message(b"x", &secret, &wrong, bot(b)),
            Err(Error::IvLength(_))
        ));
    }
    // An empty plaintext seals to the 16-byte tag alone, which is accepted;
    // anything shorter is refused before GCM runs.
    let tag_only = sc::encrypt_addon(b"", &secret, &iv, id, p, u).unwrap();
    assert_eq!(tag_only.len(), 16);
    let (plaintext, _) = sc::decrypt_addon(&tag_only, &iv, &secret, id, &[p], u).unwrap();
    assert!(plaintext.is_empty());
    for length in [0, 1, 15] {
        assert!(matches!(
            sc::decrypt_addon(&ciphertext[..length], &iv, &secret, id, &[p], u),
            Err(Error::PayloadTooShort(l)) if l == length
        ));
        assert!(matches!(
            sc::decrypt_bot_message(
                &ciphertext[..length],
                &iv,
                &secret,
                &[bot(&bot_vectors()[0])]
            ),
            Err(Error::PayloadTooShort(_))
        ));
    }
    let b = &bot_vectors()[0];
    let tag_only = sc::encrypt_bot_message(b"", &secret, &iv, bot(b)).unwrap();
    assert!(sc::decrypt_bot_message(&tag_only, &iv, &secret, &[bot(b)]).is_ok());
    // Upstream's order: the envelope (IV, then payload), then the secret, then
    // the candidates.
    assert!(matches!(
        sc::decrypt_addon(&ciphertext[..3], &[0; 11], &[0; 3], id, &[], u),
        Err(Error::IvLength(11))
    ));
    assert!(matches!(
        sc::decrypt_addon(&ciphertext[..3], &iv, &[0; 3], id, &[], u),
        Err(Error::PayloadTooShort(3))
    ));
    assert!(matches!(
        sc::decrypt_addon(&ciphertext, &iv, &[0; 3], id, &[], u),
        Err(Error::SecretLength(3))
    ));
    assert!(matches!(
        sc::decrypt_bot_message(&ciphertext[..3], &[0; 11], &[0; 3], &[]),
        Err(Error::IvLength(11))
    ));
    assert!(matches!(
        sc::decrypt_bot_message(&ciphertext, &iv, &[0; 3], &[]),
        Err(Error::SecretLength(3))
    ));
}
