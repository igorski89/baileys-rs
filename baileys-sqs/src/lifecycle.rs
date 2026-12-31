//! What the WhatsApp loop does after a connection closes, and the state the
//! loop shares with commands. Rust-only: the TypeScript connector reconnects
//! five seconds after every close except a logout (401), which `after_close`
//! keeps as the default.
use baileys_rs::auth::{Credentials, SqliteAuthStore};
use std::{
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicU32, Ordering},
    },
    time::{Duration, Instant},
};

/// The message of the 401 our own `logout()` closes with; any other 401 came
/// from the server.
pub const LOCAL_LOGOUT: &str = "Intentional Logout";

/// The fixed delay before every reconnect, as the TypeScript connector.
pub const FIXED_DELAY: Duration = Duration::from_secs(5);

/// `RELINK_WINDOW`'s default: how long the connector keeps offering QR codes
/// while no device is linked before it pauses.
pub const DEFAULT_RELINK_WINDOW: Duration = Duration::from_secs(30 * 60);

/// The waits between pairing attempts while no device is linked: the n-th
/// close in a pairing window waits the n-th entry, and the last one after.
pub const PAIRING_BACKOFF: [Duration; 4] = [
    Duration::from_secs(5),
    Duration::from_secs(30),
    Duration::from_secs(120),
    Duration::from_secs(600),
];

/// The wait after the `round`-th close (from 1) in a pairing window.
pub fn pairing_delay(round: u32) -> Duration {
    let index = (round.max(1) - 1) as usize;
    PAIRING_BACKOFF[index.min(PAIRING_BACKOFF.len() - 1)]
}

/// How a connection ended. `code` is `None` when connecting failed or the
/// event stream ended without a close.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Close<'a> {
    pub code: Option<u16>,
    pub message: Option<&'a str>,
}

impl Close<'_> {
    /// A logout the server ended the connection with: a 401 that our own
    /// `logout()` did not cause.
    pub fn server_logout(&self) -> bool {
        self.code == Some(401) && self.message != Some(LOCAL_LOGOUT)
    }
}

/// The settings and state the decision depends on.
#[derive(Debug, Clone, Copy, PartialEq, Default)]
pub struct Context {
    /// `RELINK_ON_LOGOUT=true`.
    pub relink_on_logout: bool,
    /// Whether the store held a linked device when the connection closed
    /// ([`linked`]).
    pub linked: bool,
    /// In relink mode with no device linked: where the pairing window stands.
    pub pairing: Option<Pairing>,
    /// `RECONNECT_POLICY`.
    pub policy: ReconnectPolicy,
    /// For the upstream policy: this reconnect's number since the last open
    /// connection (from 1), upstream's `Math.random()` for its delay (in
    /// `[0, 1)`), and how long the connection was open
    /// (`baileys_rs::reconnect::Context`).
    pub attempt: u32,
    pub random: f64,
    pub open_for: Option<Duration>,
}

/// `RECONNECT_POLICY` (Rust-only).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ReconnectPolicy {
    /// `fixed` (the default, and anything but `upstream`): the TypeScript
    /// connector's 5 s after every close but a logout.
    #[default]
    Fixed,
    /// `upstream`: upstream 7.3.1's `defaultReconnectPolicy`, which sockets
    /// with `autoConnect: false` use, plus stopping on 402, 405 and 406.
    Upstream,
}

impl ReconnectPolicy {
    pub fn from_env(value: Option<&str>) -> Self {
        match value {
            Some("upstream") => Self::Upstream,
            _ => Self::Fixed,
        }
    }
}

/// Codes after which the upstream policy stops (parks without a reset):
/// upstream's forbidden (403), multi-device mismatch (411) and replaced by
/// another client (440); 401 is a logout. Rust-only: also 402, 405 and 406
/// (banned, or a client WhatsApp no longer accepts), which retrying can't
/// fix either.
pub const UPSTREAM_STOP_CODES: [u16; 6] = [402, 403, 405, 406, 411, 440];

/// Upstream's delay for a close that neither stops nor relinks:
/// `baileys_rs::reconnect::default_policy_with_random`, the library's port
/// of upstream's policy (master #3666: ±25 % around 1 s, 2 s, 4 s … up to
/// 30 s; under 250 ms on the first attempt after a lost connection that was
/// open for 10 s; a 515 at once only on the first attempt). A connect that
/// failed without a code counts as an unnamed close.
pub fn upstream_delay(code: Option<u16>, context: &Context) -> Duration {
    use baileys_rs::reconnect::{Context as Policy, Initiator, default_policy_with_random};
    let policy = Policy {
        status_code: code.unwrap_or(0),
        message: String::new(),
        initiated_by: Initiator::Server,
        attempt: context.attempt,
        // Deviation: upstream stops while not paired; here only relink
        // mode's window bounds the QR codes.
        is_logged_in: true,
        open_for: context.open_for,
    };
    default_policy_with_random(&policy, context.random).unwrap_or(FIXED_DELAY)
}

/// The pairing window: QR codes (and a pairing code) are offered while no
/// device is linked, with growing waits, until `RELINK_WINDOW` has passed.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Pairing {
    /// Since the window started.
    pub elapsed: Duration,
    /// Closes in this window, counting this one (from 1).
    pub round: u32,
    /// `RELINK_WINDOW`.
    pub window: Duration,
}

/// What the loop does next.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Next {
    /// Connect again after this delay.
    Reconnect(Duration),
    /// Logged out: stop, leaving the process up (the TypeScript connector's
    /// only stop).
    LoggedOut,
    /// The server logged the device out and `RELINK_ON_LOGOUT` is on: forget
    /// the pairing and link a new device.
    Relink,
    /// No device linked and the pairing window has passed: publish
    /// `pairing_paused` and wait for a `relink` command.
    PausePairing,
    /// The upstream policy gave up on this code: stop without a reset,
    /// leaving the process up, as after a logout.
    Stop,
}

/// The decision after a close. With `RELINK_ON_LOGOUT` off it is the
/// TypeScript connector's: stop on 401, else reconnect after five seconds.
pub fn after_close(close: Close<'_>, context: Context) -> Next {
    let relink = context.relink_on_logout;
    if close.code == Some(401) {
        if !relink || !close.server_logout() {
            return Next::LoggedOut;
        }
        // Only a linked device is forgotten: a 401 while already unlinked
        // would otherwise replace the backup with an empty session.
        if context.linked {
            return Next::Relink;
        }
    }
    let upstream = context.policy == ReconnectPolicy::Upstream;
    if upstream
        && close
            .code
            .is_some_and(|code| UPSTREAM_STOP_CODES.contains(&code))
    {
        return Next::Stop;
    }
    // Upstream master #3666: at once only on the first attempt in a row.
    if upstream && close.code == Some(515) && context.attempt <= 1 {
        return Next::Reconnect(Duration::ZERO);
    }
    // The restart after a new link comes while the store is linked; any
    // other close while unlinked is a pairing attempt that ended.
    if relink
        && !context.linked
        && close.code != Some(515)
        && let Some(pairing) = context.pairing
    {
        if pairing.elapsed >= pairing.window {
            return Next::PausePairing;
        }
        return Next::Reconnect(pairing_delay(pairing.round));
    }
    if upstream {
        return Next::Reconnect(upstream_delay(close.code, &context));
    }
    Next::Reconnect(FIXED_DELAY)
}

/// Whether the credentials belong to a linked device: the test
/// `Socket::connect` uses to log in rather than register.
pub fn linked(credentials: &Credentials) -> bool {
    credentials.me.is_some() && !baileys_rs::connection::pairing_pending(credentials)
}

/// State the WhatsApp loop shares with commands; one per process.
#[derive(Clone, Default)]
pub struct Lifecycle(Arc<Shared>);

#[derive(Default)]
struct Shared {
    /// Set after a relink, until a new device's connection opens.
    unlinked: AtomicBool,
    /// `RELINK_ON_LOGOUT`, and the store, for the `relink` command.
    relink: Mutex<Option<SqliteAuthStore>>,
    /// The pairing window's start and closes, while no device is linked.
    window: Mutex<Option<(Instant, u32)>>,
    /// A `relink` command allows one more pairing code.
    fresh_code: AtomicBool,
    /// A `relink` command ends a pause.
    resume: AtomicBool,
    /// Reconnects since the last open connection, and whether one opened.
    reconnects: AtomicU32,
    opened: AtomicBool,
    /// When the current connection opened.
    opened_at: Mutex<Option<Instant>>,
    wake: tokio::sync::Notify,
}

impl Lifecycle {
    /// With `RELINK_ON_LOGOUT` on: accept `relink` commands for `store`.
    pub fn enable_relink(&self, store: SqliteAuthStore) {
        *self.0.relink.lock().expect("relink store") = Some(store);
    }

    /// The `relink` command: when no device is linked, start the pairing
    /// window again at once and allow one more pairing code. Refused when a
    /// device is linked: it never logs out.
    pub fn request_relink(&self) -> Result<(), String> {
        let store = self.0.relink.lock().expect("relink store").clone();
        let Some(store) = store else {
            return Err("relink needs RELINK_ON_LOGOUT=true".into());
        };
        let credentials = store.load_credentials().map_err(|e| e.to_string())?;
        if linked(&credentials) {
            return Err(
                "A device is linked; relink only restarts pairing when none is, and never logs out"
                    .into(),
            );
        }
        self.start_window();
        self.0.fresh_code.store(true, Ordering::Relaxed);
        self.0.resume.store(true, Ordering::Relaxed);
        self.0.wake.notify_one();
        Ok(())
    }

    /// Start (or restart) the pairing window now.
    pub fn start_window(&self) {
        *self.0.window.lock().expect("pairing window") = Some((Instant::now(), 0));
    }

    /// No device linked: count a close in the pairing window (starting one
    /// if none is running) and say where it stands.
    pub fn pairing_close(&self, window: Duration) -> Pairing {
        let mut state = self.0.window.lock().expect("pairing window");
        let (started, round) = state.get_or_insert_with(|| (Instant::now(), 0));
        *round += 1;
        Pairing {
            elapsed: started.elapsed(),
            round: *round,
            window,
        }
    }

    /// A device is linked: no pairing window.
    pub fn end_window(&self) {
        *self.0.window.lock().expect("pairing window") = None;
    }

    /// Whether a `relink` command allowed a new pairing code since the last
    /// call.
    pub fn take_fresh_code(&self) -> bool {
        self.0.fresh_code.swap(false, Ordering::Relaxed)
    }

    /// Forget a `relink` that came while no pause was due.
    pub fn clear_resume(&self) {
        self.0.resume.store(false, Ordering::Relaxed);
    }

    /// Wait for a `relink` command to end a pause.
    pub async fn resumed(&self) {
        loop {
            let woken = self.0.wake.notified();
            if self.0.resume.swap(false, Ordering::Relaxed) {
                return;
            }
            woken.await;
        }
    }

    /// A connection opened: the next reconnect is the first again.
    pub fn opened(&self) {
        self.0.opened.store(true, Ordering::Relaxed);
        if let Ok(mut at) = self.0.opened_at.lock() {
            *at = Some(Instant::now());
        }
    }

    /// How long the connection that just ended was open, if it opened
    /// (upstream master #3522's `openForMs`). Taken once per close.
    pub fn open_for(&self) -> Option<Duration> {
        self.0
            .opened_at
            .lock()
            .ok()
            .and_then(|mut at| at.take())
            .map(|at| at.elapsed())
    }

    /// The number of the reconnect being decided, from 1.
    pub fn attempt(&self) -> u32 {
        if self.0.opened.swap(false, Ordering::Relaxed) {
            self.0.reconnects.store(0, Ordering::Relaxed);
        }
        self.0.reconnects.load(Ordering::Relaxed) + 1
    }

    /// Count the decision: a reconnect, or the end of reconnecting.
    pub fn record(&self, reconnecting: bool) {
        if reconnecting {
            self.0.reconnects.fetch_add(1, Ordering::Relaxed);
        } else {
            self.0.reconnects.store(0, Ordering::Relaxed);
        }
    }

    /// Wait for a `relink` command.
    pub async fn relink_requested(&self) {
        self.0.wake.notified().await;
    }

    /// Whether the device was forgotten after a logout and no new one has
    /// connected yet; commands then fail instead of reaching the socket.
    pub fn unlinked(&self) -> bool {
        self.0.unlinked.load(Ordering::Relaxed)
    }
    pub fn set_unlinked(&self, unlinked: bool) {
        self.0.unlinked.store(unlinked, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const CODES: [Option<u16>; 14] = [
        None,
        Some(401),
        Some(402),
        Some(403),
        Some(405),
        Some(406),
        Some(408),
        Some(411),
        Some(428),
        Some(440),
        Some(500),
        Some(503),
        Some(515),
        Some(516),
    ];

    fn close(code: Option<u16>, message: &str) -> Close<'_> {
        Close {
            code,
            message: Some(message),
        }
    }

    /// Off, every close is decided as the TypeScript connector does
    /// (`code != 401` reconnects after 5 s), whatever the store holds.
    #[test]
    fn the_default_stops_on_401_and_otherwise_waits_five_seconds() {
        for linked in [false, true] {
            let context = Context {
                relink_on_logout: false,
                linked,
                pairing: Some(Pairing {
                    elapsed: Duration::from_secs(3600),
                    round: 9,
                    window: DEFAULT_RELINK_WINDOW,
                }),
                ..Default::default()
            };
            for code in CODES {
                for message in [
                    "Connection Failure",
                    LOCAL_LOGOUT,
                    "Stream Errored (conflict)",
                ] {
                    let expected = if code == Some(401) {
                        Next::LoggedOut
                    } else {
                        Next::Reconnect(Duration::from_secs(5))
                    };
                    assert_eq!(
                        after_close(close(code, message), context),
                        expected,
                        "{code:?} {message} linked={linked}"
                    );
                }
            }
            let ended = Close {
                code: None,
                message: None,
            };
            assert_eq!(after_close(ended, context), Next::Reconnect(FIXED_DELAY));
        }
    }

    #[test]
    fn relink_mode_relinks_only_after_a_server_logout_of_a_linked_device() {
        let on = |linked| Context {
            relink_on_logout: true,
            linked,
            pairing: None,
            ..Default::default()
        };
        for message in ["Connection Failure", "Stream Errored (conflict)"] {
            assert_eq!(
                after_close(close(Some(401), message), on(true)),
                Next::Relink
            );
            // Nothing linked to forget: keep pairing (see the window below).
            assert_eq!(
                after_close(close(Some(401), message), on(false)),
                Next::Reconnect(FIXED_DELAY)
            );
        }
        // Our own logout is never undone by linking again.
        for linked in [false, true] {
            assert_eq!(
                after_close(close(Some(401), LOCAL_LOGOUT), on(linked)),
                Next::LoggedOut
            );
        }
        // Every other close, including a failed connect, is as before.
        for code in CODES.into_iter().filter(|c| *c != Some(401)) {
            assert_eq!(
                after_close(close(code, "x"), on(true)),
                Next::Reconnect(FIXED_DELAY),
                "{code:?}"
            );
        }
        assert_eq!(
            after_close(
                Close {
                    code: None,
                    message: None
                },
                on(true)
            ),
            Next::Reconnect(FIXED_DELAY)
        );
    }

    /// While no device is linked, relink mode waits 5 s, 30 s, 2 min, then
    /// 10 min between pairing attempts, and pauses once the window passed.
    #[test]
    fn pairing_backs_off_and_pauses_after_the_window() {
        let minutes = |m: u64| Duration::from_secs(60 * m);
        let unlinked = |elapsed, round| Context {
            relink_on_logout: true,
            linked: false,
            pairing: Some(Pairing {
                elapsed,
                round,
                window: minutes(30),
            }),
            ..Default::default()
        };
        let delays: Vec<_> = (1..=6)
            .map(|round| {
                after_close(
                    close(Some(408), "QR refs attempts ended"),
                    unlinked(minutes(1), round),
                )
            })
            .collect();
        let secs = |s| Next::Reconnect(Duration::from_secs(s));
        assert_eq!(
            delays,
            [
                secs(5),
                secs(30),
                secs(120),
                secs(600),
                secs(600),
                secs(600)
            ]
        );
        // A failed connect or a server 401 while unlinked is a pairing attempt too.
        assert_eq!(
            after_close(
                Close {
                    code: None,
                    message: None
                },
                unlinked(minutes(1), 2)
            ),
            secs(30)
        );
        assert_eq!(
            after_close(
                close(Some(401), "Connection Failure"),
                unlinked(minutes(1), 1)
            ),
            secs(5)
        );
        // The window has passed.
        assert_eq!(
            after_close(close(Some(408), "x"), unlinked(minutes(30), 3)),
            Next::PausePairing
        );
        assert_eq!(
            after_close(close(Some(408), "x"), unlinked(minutes(29), 3)),
            secs(120)
        );
        // The restart after a new link, and a linked store, are not pairing.
        assert_eq!(
            after_close(
                close(Some(515), "restart required"),
                unlinked(minutes(40), 3)
            ),
            secs(5)
        );
        let mut linked = unlinked(minutes(40), 3);
        linked.linked = true;
        assert_eq!(after_close(close(Some(408), "x"), linked), secs(5));
        // Off, the window is never applied.
        let mut off = unlinked(minutes(40), 3);
        off.relink_on_logout = false;
        assert_eq!(after_close(close(Some(408), "x"), off), secs(5));
        assert_eq!(pairing_delay(0), Duration::from_secs(5));
    }

    /// Upstream 7.3.1's `defaultReconnectPolicy` table
    /// (`__tests__/Socket/lifecycle.test.ts`), as the connector applies it.
    #[test]
    fn the_upstream_policy_follows_upstreams_table() {
        let base = Context {
            linked: true,
            policy: ReconnectPolicy::Upstream,
            attempt: 1,
            ..Default::default()
        };
        // Restarts at once after the post-pairing restart, even before login.
        for linked in [false, true] {
            for relink_on_logout in [false, true] {
                let context = Context {
                    linked,
                    relink_on_logout,
                    ..base
                };
                assert_eq!(
                    after_close(close(Some(515), "restart required"), context),
                    Next::Reconnect(Duration::ZERO)
                );
            }
        }
        // Stops on logged out, forbidden, replaced, multi-device mismatch,
        // and (Rust-only) 402, 405 and 406.
        assert_eq!(
            after_close(close(Some(401), "Connection Failure"), base),
            Next::LoggedOut
        );
        for code in [403, 440, 411, 402, 405, 406] {
            assert_eq!(
                after_close(close(Some(code), "x"), base),
                Next::Stop,
                "{code}"
            );
            let relinking = Context {
                relink_on_logout: true,
                linked: false,
                ..base
            };
            assert_eq!(
                after_close(close(Some(code), "x"), relinking),
                Next::Stop,
                "{code}"
            );
        }
        // Relink mode still handles a server logout.
        let relinking = Context {
            relink_on_logout: true,
            ..base
        };
        assert_eq!(
            after_close(close(Some(401), "Connection Failure"), relinking),
            Next::Relink
        );
        // Upstream master #3666: ±25 % around 1 s, 2 s, 4 s … up to 30 s.
        let delay = |attempt, random| {
            after_close(
                close(Some(428), "Connection Closed"),
                Context {
                    attempt,
                    random,
                    ..base
                },
            )
        };
        let ms = |ms| Next::Reconnect(Duration::from_millis(ms));
        assert_eq!(delay(1, 0.0), ms(750));
        assert_eq!(delay(1, 0.999999), ms(1249));
        assert_eq!(delay(2, 0.5), ms(2000));
        assert_eq!(delay(3, 0.0), ms(3000));
        assert_eq!(delay(5, 0.0), ms(12_000));
        assert_eq!(delay(6, 0.0), ms(22_500));
        assert_eq!(delay(20, 0.999999), ms(29_999));
        assert_eq!(delay(0, 0.0), ms(750));
        // Upstream master #3522: the first after a lost connection that was
        // open for 10 s waits under 250 ms only.
        let stable = Context {
            open_for: Some(Duration::from_secs(10)),
            random: 0.5,
            ..base
        };
        assert_eq!(after_close(close(Some(428), "x"), stable), ms(125));
        assert_eq!(after_close(close(Some(408), "x"), stable), ms(125));
        assert_eq!(after_close(close(Some(500), "x"), stable), ms(1000));
        // Upstream master #3666: a 515 at once only on the first attempt.
        let again = Context { attempt: 2, ..base };
        assert_eq!(after_close(close(Some(515), "x"), again), ms(1500));
        // A failed connect backs off too.
        let failed = Context { attempt: 2, ..base };
        assert_eq!(
            after_close(
                Close {
                    code: None,
                    message: None
                },
                failed
            ),
            ms(1500)
        );
        // Deviation: before pairing (QR codes ran out) it keeps trying
        // without relink mode, where upstream stops.
        let unpaired = Context {
            linked: false,
            attempt: 4,
            ..base
        };
        assert_eq!(
            after_close(close(Some(408), "QR refs attempts ended"), unpaired),
            ms(6000)
        );
        // With relink mode, the pairing window decides instead.
        let window = Context {
            relink_on_logout: true,
            linked: false,
            pairing: Some(Pairing {
                elapsed: Duration::ZERO,
                round: 2,
                window: DEFAULT_RELINK_WINDOW,
            }),
            ..base
        };
        assert_eq!(after_close(close(Some(408), "x"), window), ms(30_000));
        // Fixed, none of this applies.
        let fixed = Context {
            policy: ReconnectPolicy::Fixed,
            ..base
        };
        for code in [403, 440, 411, 402, 405, 406, 515, 428] {
            assert_eq!(
                after_close(close(Some(code), "x"), fixed),
                Next::Reconnect(FIXED_DELAY)
            );
        }
    }

    #[test]
    fn the_policy_is_upstream_only_when_asked_for() {
        assert_eq!(
            ReconnectPolicy::from_env(Some("upstream")),
            ReconnectPolicy::Upstream
        );
        for other in [None, Some("fixed"), Some("Upstream"), Some("")] {
            assert_eq!(ReconnectPolicy::from_env(other), ReconnectPolicy::Fixed);
        }
    }

    #[test]
    fn attempts_count_from_the_last_open_connection() {
        let lifecycle = Lifecycle::default();
        assert_eq!(lifecycle.open_for(), None);
        assert_eq!(lifecycle.attempt(), 1);
        lifecycle.record(true);
        lifecycle.record(true);
        assert_eq!(lifecycle.attempt(), 3);
        lifecycle.opened();
        assert!(lifecycle.open_for().is_some());
        // Taken once per close.
        assert_eq!(lifecycle.open_for(), None);
        assert_eq!(lifecycle.attempt(), 1);
        lifecycle.record(true);
        assert_eq!(lifecycle.attempt(), 2);
        lifecycle.record(false);
        assert_eq!(lifecycle.attempt(), 1);
    }

    #[test]
    fn a_device_is_linked_once_it_has_an_identity_and_no_pending_code() {
        let mut credentials = Credentials::generate().unwrap();
        assert!(!linked(&credentials));
        credentials.me = Some(baileys_rs::auth::Contact {
            id: "100:5@s.whatsapp.net".into(),
            ..Default::default()
        });
        assert!(linked(&credentials));
        // A pairing code requested but not yet entered.
        credentials.pairing_code = Some("ABCD1234".into());
        assert!(!linked(&credentials));
    }
}
