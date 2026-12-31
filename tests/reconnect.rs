//! Upstream's `defaultReconnectPolicy` as of master #3666 (with #3522's
//! `openForMs`): every decision of `tests/fixtures/reconnect.json` (from
//! `scripts/generate-reconnect-fixtures.mjs`, run on upstream's own source at
//! b6a92d5e) and the cases of its `reconnect.test.ts` and `lifecycle.test.ts`.
use baileys_rs::{
    connection::disconnect_reason,
    reconnect::{
        self, Context, FATAL_STATUS_CODES, IMMEDIATE_JITTER, Initiator, JITTER_RATIO,
        LOST_STATUS_CODES, MAX_BACKOFF, Reconnect, STABLE_AFTER, backoff, default_policy,
        default_policy_with_random,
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
        open_for: None,
    }
}

#[test]
fn every_decision_matches_upstream() {
    let cases: Vec<Value> = serde_json::from_str(include_str!("fixtures/reconnect.json")).unwrap();
    assert_eq!(cases.len(), 3780);
    for case in &cases {
        let mut context = context(
            case["statusCode"].as_u64().unwrap() as u16,
            initiator(case["initiatedBy"].as_str().unwrap()),
            case["attempt"].as_u64().unwrap() as u32,
            case["isLoggedIn"].as_bool().unwrap(),
        );
        context.open_for = case["openForMs"].as_u64().map(Duration::from_millis);
        for (random, name) in [(0.0, "lowest"), (0.5, "middle"), (0.999999, "highest")] {
            assert_eq!(
                default_policy_with_random(&context, random),
                delay(&case[name]),
                "{case} {name}"
            );
        }
        let lowest = delay(&case["lowest"]);
        let highest = delay(&case["highest"]);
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

/// Upstream master #3666 (`reconnect.test.ts`): a 515 reconnects at once
/// only on the first attempt in a row; repeated ones back off, or stop if
/// not paired yet.
#[test]
fn a_repeated_restart_backs_off() {
    let restart = |attempt, logged_in| {
        context(
            disconnect_reason::RESTART_REQUIRED,
            Initiator::Server,
            attempt,
            logged_in,
        )
    };
    assert_eq!(default_policy(&restart(1, true)), Some(Duration::ZERO));
    assert_eq!(default_policy(&restart(0, false)), Some(Duration::ZERO));
    assert_eq!(
        default_policy_with_random(&restart(2, true), 0.0),
        Some(Duration::from_millis(1500))
    );
    assert_eq!(default_policy(&restart(2, false)), None);
}

/// Upstream master #3666: ±25 % around each backoff, capped at 30 s.
#[test]
fn the_wait_is_spread_by_a_quarter_either_way() {
    assert_eq!(JITTER_RATIO, 0.25);
    let lost = |attempt| context(500, Initiator::Server, attempt, true);
    for (attempt, low, high) in [
        (1, 750, 1249),
        (2, 1500, 2499),
        (3, 3000, 4999),
        (5, 12_000, 19_999),
        (6, 22_500, 29_999),
        (20, 22_500, 29_999),
    ] {
        assert_eq!(
            default_policy_with_random(&lost(attempt), 0.0),
            Some(Duration::from_millis(low)),
            "{attempt}"
        );
        assert_eq!(
            default_policy_with_random(&lost(attempt), 0.999999),
            Some(Duration::from_millis(high)),
            "{attempt}"
        );
    }
}

/// Upstream master #3522: the first reconnect after a lost connection
/// (408, 428) that was open for 10 s waits only the immediate jitter.
#[test]
fn a_stable_connection_that_was_lost_reconnects_at_once() {
    assert_eq!(LOST_STATUS_CODES, [428, 408]);
    for code in LOST_STATUS_CODES {
        let mut stable = context(code, Initiator::Transport, 1, true);
        stable.open_for = Some(STABLE_AFTER);
        assert_eq!(
            default_policy_with_random(&stable, 0.0),
            Some(Duration::ZERO)
        );
        assert_eq!(
            default_policy_with_random(&stable, 0.999999),
            Some(IMMEDIATE_JITTER - Duration::from_millis(1))
        );
        stable.open_for = Some(STABLE_AFTER - Duration::from_millis(1));
        assert_eq!(
            default_policy_with_random(&stable, 0.0),
            Some(Duration::from_millis(750))
        );
        stable.open_for = Some(STABLE_AFTER);
        stable.attempt = 2;
        assert_eq!(
            default_policy_with_random(&stable, 0.0),
            Some(Duration::from_millis(1500))
        );
    }
    let mut other = context(500, Initiator::Server, 1, true);
    other.open_for = Some(Duration::from_secs(60));
    assert_eq!(
        default_policy_with_random(&other, 0.0),
        Some(Duration::from_millis(750))
    );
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
    // Upstream master #3666: a local close stops first, a 515 too.
    let local = context(
        disconnect_reason::RESTART_REQUIRED,
        Initiator::Local,
        1,
        true,
    );
    assert_eq!(default_policy(&local), None);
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
    assert!(first >= Duration::from_millis(750) && first < Duration::from_millis(1250));
    let late = default_policy(&context(428, Initiator::Transport, 20, true)).unwrap();
    assert!(late >= Duration::from_millis(22_500) && late < MAX_BACKOFF);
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
