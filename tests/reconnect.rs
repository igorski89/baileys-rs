//! Upstream 7.3.1's `defaultReconnectPolicy`: every decision of
//! `tests/fixtures/reconnect.json` (from `scripts/generate-reconnect-fixtures.mjs`,
//! run against the built 7.3.1) and the cases of its `lifecycle.test.ts`.
use baileys_rs::{
    connection::disconnect_reason,
    reconnect::{
        self, Context, FATAL_STATUS_CODES, Initiator, MAX_BACKOFF, Reconnect, backoff,
        default_policy, default_policy_with_jitter,
    },
    socket::SocketStatus,
};
use serde_json::Value;
use std::time::Duration;

fn initiator(name: &str) -> Initiator {
    match name {
        "local" => Initiator::Local,
        "server" => Initiator::Server,
        "transport" => Initiator::Transport,
        other => panic!("{other}"),
    }
}

fn delay(value: &Value) -> Option<Duration> {
    match value {
        Value::Bool(false) => None,
        Value::Number(ms) => Some(Duration::from_millis(ms.as_u64().unwrap())),
        other => panic!("{other}"),
    }
}

fn context(status_code: u16, initiated_by: Initiator, attempt: u32, is_logged_in: bool) -> Context {
    Context {
        status_code,
        message: String::new(),
        initiated_by,
        attempt,
        is_logged_in,
    }
}

#[test]
fn every_decision_matches_upstream() {
    let cases: Vec<Value> = serde_json::from_str(include_str!("fixtures/reconnect.json")).unwrap();
    assert_eq!(cases.len(), 756);
    for case in &cases {
        let context = context(
            case["statusCode"].as_u64().unwrap() as u16,
            initiator(case["initiatedBy"].as_str().unwrap()),
            case["attempt"].as_u64().unwrap() as u32,
            case["isLoggedIn"].as_bool().unwrap(),
        );
        let lowest = delay(&case["lowest"]);
        let highest = delay(&case["highest"]);
        assert_eq!(
            default_policy_with_jitter(&context, Duration::ZERO),
            lowest,
            "{case}"
        );
        // Upstream's jitter is floor(random * 250): at most 249 ms.
        assert_eq!(
            default_policy_with_jitter(&context, Duration::from_millis(249)),
            highest,
            "{case}"
        );
        let random = default_policy(&context);
        assert_eq!(random.is_some(), lowest.is_some(), "{case}");
        if let (Some(random), Some(lowest), Some(highest)) = (random, lowest, highest) {
            assert!(lowest <= random && random <= highest, "{case}: {random:?}");
        }
        assert_eq!(
            Reconnect::Default.decide(&context).is_some(),
            lowest.is_some(),
            "{case}"
        );
    }
}

#[test]
fn restarts_at_once_after_the_post_pairing_restart_even_before_login() {
    let restart = context(
        disconnect_reason::RESTART_REQUIRED,
        Initiator::Server,
        1,
        false,
    );
    assert_eq!(default_policy(&restart), Some(Duration::ZERO));
    // Even a local 515, as upstream checks it first.
    let local = context(
        disconnect_reason::RESTART_REQUIRED,
        Initiator::Local,
        3,
        true,
    );
    assert_eq!(default_policy(&local), Some(Duration::ZERO));
}

#[test]
fn stops_on_the_fatal_codes_after_a_local_close_and_before_pairing() {
    assert_eq!(FATAL_STATUS_CODES, [401, 403, 440, 411]);
    for code in FATAL_STATUS_CODES {
        assert_eq!(
            default_policy(&context(code, Initiator::Server, 1, true)),
            None
        );
    }
    assert_eq!(
        default_policy(&context(428, Initiator::Local, 1, true)),
        None
    );
    assert_eq!(
        default_policy(&context(408, Initiator::Server, 1, false)),
        None
    );
    assert!(default_policy(&context(428, Initiator::Transport, 1, true)).is_some());
    assert!(default_policy(&context(500, Initiator::Server, 1, true)).is_some());
}

#[test]
fn backs_off_exponentially_up_to_30_seconds() {
    let delays: Vec<_> = (0..=8).map(backoff).collect();
    assert_eq!(
        delays,
        [1, 1, 2, 4, 8, 16, 30, 30, 30].map(Duration::from_secs)
    );
    assert_eq!(backoff(u32::MAX), MAX_BACKOFF);
    let first = default_policy(&context(428, Initiator::Transport, 1, true)).unwrap();
    assert!(first >= Duration::from_millis(1000) && first < Duration::from_millis(1250));
    let late = default_policy(&context(428, Initiator::Transport, 20, true)).unwrap();
    assert!(late >= Duration::from_secs(30) && late < Duration::from_millis(30_250));
}

#[test]
fn off_never_reconnects_and_a_policy_decides_alone() {
    let transport = context(428, Initiator::Transport, 1, true);
    assert_eq!(Reconnect::Off.decide(&transport), None);
    let restart = context(515, Initiator::Server, 1, true);
    assert_eq!(Reconnect::Off.decide(&restart), None);
    let custom = Reconnect::policy(|context| {
        (context.status_code == disconnect_reason::FORBIDDEN).then_some(Duration::from_secs(60))
    });
    assert_eq!(
        custom.decide(&context(403, Initiator::Server, 9, false)),
        Some(Duration::from_secs(60))
    );
    assert_eq!(custom.decide(&transport), None);
    assert!(matches!(Reconnect::default(), Reconnect::Default));
    assert_eq!(format!("{custom:?}"), "Policy(..)");
}

#[test]
fn upstream_names() {
    assert_eq!(
        [Initiator::Local, Initiator::Server, Initiator::Transport].map(Initiator::as_str),
        ["local", "server", "transport"]
    );
    assert_eq!(
        [
            SocketStatus::Idle,
            SocketStatus::Connecting,
            SocketStatus::Open,
            SocketStatus::Closing,
            SocketStatus::Reconnecting,
            SocketStatus::Closed,
            SocketStatus::Destroyed,
        ]
        .map(SocketStatus::as_str),
        [
            "idle",
            "connecting",
            "open",
            "closing",
            "reconnecting",
            "closed",
            "destroyed"
        ]
    );
    let _ = reconnect::default_policy;
}
