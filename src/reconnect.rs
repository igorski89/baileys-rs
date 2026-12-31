//! Upstream's reconnect policy (`Utils/reconnect.ts`, as of master #3666) and
//! the types sockets made with [`crate::socket::Socket::new`] (upstream's
//! `autoConnect: false`) use to decide whether to connect again after a
//! connection ended.
use crate::connection::disconnect_reason;
use std::{fmt, sync::Arc, time::Duration};

/// Who ended a connection (upstream's `DisconnectInitiator`): this process,
/// the WhatsApp server, or the network or WebSocket.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Initiator {
    Local,
    Server,
    Transport,
}

impl Initiator {
    /// Upstream's string: `local`, `server` or `transport`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Local => "local",
            Self::Server => "server",
            Self::Transport => "transport",
        }
    }
}

/// What a reconnect policy decides on (upstream's `ReconnectContext`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Context {
    /// The close code (see [`disconnect_reason`]); upstream's `statusCode`.
    pub status_code: u16,
    /// The message of upstream's Boom error for the close; upstream passes
    /// the error itself.
    pub message: String,
    /// Who ended the connection.
    pub initiated_by: Initiator,
    /// 1 for the first reconnect after a connection opened or
    /// [`crate::socket::Socket::open`] was called.
    pub attempt: u32,
    /// Whether the account is paired: the stored credentials have `me`
    /// (upstream's `!!creds.me?.id`).
    pub is_logged_in: bool,
    /// How long the connection that ended was open, from its login to the
    /// start of its close; `None` if it never opened (upstream master
    /// #3522's `openForMs`, absent counts as 0).
    pub open_for: Option<Duration>,
}

/// Upstream's `ReconnectPolicy`: the delay before the next attempt, or `None`
/// to stay disconnected (upstream's `false`).
pub type PolicyFn = dyn Fn(&Context) -> Option<Duration> + Send + Sync;

/// `Config::reconnect` (upstream's `reconnect` option). It only applies to
/// sockets made with [`crate::socket::Socket::new`];
/// [`crate::socket::Socket::connect`] logs a warning and ignores anything
/// but the default, as upstream does with `autoConnect` on.
#[derive(Clone, Default)]
pub enum Reconnect {
    /// [`default_policy`] (upstream's `true` or omitted).
    #[default]
    Default,
    /// Never reconnect by itself (upstream's `false`).
    Off,
    /// Decide per disconnect (upstream's function).
    Policy(Arc<PolicyFn>),
}

impl Reconnect {
    /// A policy from a closure.
    pub fn policy(policy: impl Fn(&Context) -> Option<Duration> + Send + Sync + 'static) -> Self {
        Self::Policy(Arc::new(policy))
    }
    pub(crate) fn is_default(&self) -> bool {
        matches!(self, Self::Default)
    }
    /// The decision for `context`; `None` when reconnecting is off.
    pub fn decide(&self, context: &Context) -> Option<Duration> {
        match self {
            Self::Default => default_policy(context),
            Self::Off => None,
            Self::Policy(policy) => policy(context),
        }
    }
}

impl fmt::Debug for Reconnect {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Default => f.write_str("Default"),
            Self::Off => f.write_str("Off"),
            Self::Policy(_) => f.write_str("Policy(..)"),
        }
    }
}

/// Close codes after which reconnecting cannot help: the session is gone or
/// another client took over (upstream's `FATAL_STATUS_CODES`).
pub const FATAL_STATUS_CODES: [u16; 4] = [
    disconnect_reason::LOGGED_OUT,
    disconnect_reason::FORBIDDEN,
    disconnect_reason::CONNECTION_REPLACED,
    disconnect_reason::MULTIDEVICE_MISMATCH,
];

/// The longest wait between attempts (upstream's `MAX_BACKOFF_MS`).
pub const MAX_BACKOFF: Duration = Duration::from_secs(30);

/// Upstream's backoff without its jitter: 1 s, 2 s, 4 s, 8 s, 16 s, then 30 s,
/// for attempt 1, 2, … (attempt 0 counts as 1).
pub fn backoff(attempt: u32) -> Duration {
    let exponent = attempt.saturating_sub(1).min(5);
    Duration::from_millis(1000u64 << exponent).min(MAX_BACKOFF)
}

/// How far each backoff is spread either way (upstream master #3666's
/// `JITTER_RATIO`), so many reconnecting clients don't fire together.
pub const JITTER_RATIO: f64 = 0.25;

/// The random part of an immediate reconnect after a stable connection
/// (upstream's `IMMEDIATE_JITTER_MS`): under 250 ms.
pub const IMMEDIATE_JITTER: Duration = Duration::from_millis(250);

/// A connection open this long worked, so the first reconnect after it
/// doesn't wait (upstream master #3522's `STABLE_AFTER_MS`, WhatsApp Web's).
pub const STABLE_AFTER: Duration = Duration::from_secs(10);

/// Close codes of a connection that was lost, or that the server ended
/// without naming an error (upstream's `LOST_STATUS_CODES`).
pub const LOST_STATUS_CODES: [u16; 2] = [
    disconnect_reason::CONNECTION_CLOSED,
    disconnect_reason::CONNECTION_LOST,
];

/// Upstream's `defaultReconnectPolicy` (master #3666):
/// - closed by this process (`disconnect()`, `logout()`, the QR codes ran
///   out): stop
/// - logged out, forbidden, replaced by another client, multi-device
///   mismatch: stop
/// - restart required (515, sent after pairing): reconnect at once on the
///   first attempt in a row; repeated 515s without an open connection in
///   between fall through to the backoff (or stop if not paired yet)
/// - not paired yet: stop, so a QR loop does not run for ever
/// - anything else: back off 1 s, 2 s, 4 s … up to 30 s, spread by ±25 %
///   and capped at 30 s. The first attempt after a lost connection (408,
///   428) that was open for 10 s doesn't wait, apart from under 250 ms.
pub fn default_policy(context: &Context) -> Option<Duration> {
    let mut random = [0; 8];
    let random = match getrandom::fill(&mut random) {
        // 53 random bits, as a double in [0, 1) like Math.random.
        Ok(()) => (u64::from_le_bytes(random) >> 11) as f64 / (1u64 << 53) as f64,
        Err(_) => 0.0,
    };
    default_policy_with_random(context, random)
}

/// [`default_policy`] with upstream's `Math.random()` given, in `[0, 1)`.
pub fn default_policy_with_random(context: &Context, random: f64) -> Option<Duration> {
    if context.initiated_by == Initiator::Local || FATAL_STATUS_CODES.contains(&context.status_code)
    {
        return None;
    }
    if context.status_code == disconnect_reason::RESTART_REQUIRED && context.attempt <= 1 {
        return Some(Duration::ZERO);
    }
    if !context.is_logged_in {
        return None;
    }
    let random = random.clamp(0.0, 1.0);
    if LOST_STATUS_CODES.contains(&context.status_code)
        && context.attempt == 1
        && context.open_for.unwrap_or_default() >= STABLE_AFTER
    {
        return Some(Duration::from_millis(
            (random * IMMEDIATE_JITTER.as_millis() as f64).floor() as u64,
        ));
    }
    let backoff = backoff(context.attempt).as_millis() as f64;
    let cap = MAX_BACKOFF.as_millis() as f64;
    let min = (backoff * (1.0 - JITTER_RATIO)).round();
    let max = cap.min((backoff * (1.0 + JITTER_RATIO)).round());
    Some(Duration::from_millis(
        (min + (random * (max - min)).floor()) as u64,
    ))
}
