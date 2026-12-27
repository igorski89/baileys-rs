//! What the WhatsApp loop does after a connection closes, and the state the
//! loop shares with commands. Rust-only: the TypeScript connector reconnects
//! five seconds after every close except a logout (401), which `after_close`
//! keeps as the default.
use baileys_rs::auth::Credentials;
use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};

/// The message of the 401 our own `logout()` closes with; any other 401 came
/// from the server.
pub const LOCAL_LOGOUT: &str = "Intentional Logout";

/// The fixed delay before every reconnect, as the TypeScript connector.
pub const FIXED_DELAY: Duration = Duration::from_secs(5);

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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct Context {
    /// `RELINK_ON_LOGOUT=true`.
    pub relink_on_logout: bool,
    /// Whether the store held a linked device when the connection closed
    /// ([`linked`]).
    pub linked: bool,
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
}

/// The decision after a close. With `RELINK_ON_LOGOUT` off it is the
/// TypeScript connector's: stop on 401, else reconnect after five seconds.
pub fn after_close(close: Close<'_>, context: Context) -> Next {
    if context.relink_on_logout && close.code == Some(401) {
        // Only a linked device is forgotten: a 401 while already unlinked
        // would otherwise replace the backup with an empty session.
        return match (close.server_logout(), context.linked) {
            (true, true) => Next::Relink,
            (true, false) => Next::Reconnect(FIXED_DELAY),
            (false, _) => Next::LoggedOut,
        };
    }
    if close.code == Some(401) {
        return Next::LoggedOut;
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
}

impl Lifecycle {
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
        };
        for message in ["Connection Failure", "Stream Errored (conflict)"] {
            assert_eq!(
                after_close(close(Some(401), message), on(true)),
                Next::Relink
            );
            // Nothing linked to forget: keep pairing.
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
