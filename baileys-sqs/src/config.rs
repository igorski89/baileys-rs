//! Environment variables, with the TypeScript connector's names and defaults.
use std::path::{Path, PathBuf};

fn var(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.is_empty())
}

/// `AUTH_TOKEN` as read from the environment. Unset means no authentication,
/// as upstream. Set but empty (a deploy whose secret did not resolve) is an
/// error, where upstream treats it as unset and serves the endpoint open.
pub fn auth_token(raw: Option<std::ffi::OsString>) -> Result<Option<String>, String> {
    match raw {
        None => Ok(None),
        Some(value) if value.is_empty() => Err(
            "AUTH_TOKEN is set but empty; set a token, or unset AUTH_TOKEN to run the HTTP endpoint without authentication"
                .into(),
        ),
        Some(value) => value
            .into_string()
            .map(Some)
            .map_err(|_| "AUTH_TOKEN is not valid UTF-8".into()),
    }
}

/// `parseInt` for a decimal prefix; `None` where JavaScript yields NaN.
fn parse_int(text: &str) -> Option<i64> {
    let text = text.trim_start_matches(crate::js::is_space);
    let (sign, digits) = match text.strip_prefix('-') {
        Some(rest) => (-1, rest),
        None => (1, text.strip_prefix('+').unwrap_or(text)),
    };
    let end = digits
        .find(|c: char| !c.is_ascii_digit())
        .unwrap_or(digits.len());
    digits[..end].parse::<i64>().ok().map(|n| sign * n)
}

/// One AWS service's connection settings.
#[derive(Debug, Clone, Default)]
pub struct AwsService {
    pub region: String,
    pub endpoint_url: Option<String>,
    pub access_key_id: Option<String>,
    pub secret_access_key: Option<String>,
}

impl AwsService {
    /// A client config: explicit region, endpoint and static credentials when
    /// both keys are set; otherwise the SDK's default chain, as the JS SDK.
    pub async fn sdk_config(&self) -> aws_config::SdkConfig {
        let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest())
            .region(aws_config::Region::new(self.region.clone()));
        if let Some(endpoint) = &self.endpoint_url {
            loader = loader.endpoint_url(endpoint);
        }
        if let (Some(id), Some(secret)) = (&self.access_key_id, &self.secret_access_key) {
            loader = loader.credentials_provider(aws_credential_types::Credentials::new(
                id,
                secret,
                None,
                None,
                "environment",
            ));
        }
        loader.load().await
    }
}

#[derive(Debug, Clone)]
pub struct S3Settings {
    pub bucket: String,
    pub prefix: String,
    pub service: AwsService,
    pub public_url: Option<String>,
    pub force_path_style: bool,
    pub url_expiration_seconds: u64,
}

/// Where the session lives: a SQLite file, or memory only
/// (`SESSION_DIR=:memory:`).
#[derive(Debug, Clone, PartialEq)]
pub enum SessionDb {
    Memory,
    File(PathBuf),
}

impl SessionDb {
    /// The database's folder, where a TypeScript connector's session files
    /// are imported from; none for an in-memory session.
    pub fn folder(&self) -> Option<&Path> {
        match self {
            Self::Memory => None,
            Self::File(path) => Some(
                path.parent()
                    .filter(|f| !f.as_os_str().is_empty())
                    .unwrap_or(Path::new(".")),
            ),
        }
    }
}

impl std::fmt::Display for SessionDb {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Memory => f.write_str(":memory:"),
            Self::File(path) => write!(f, "{}", path.display()),
        }
    }
}

/// The session database: `auth.sqlite3` in `SESSION_DIR`. Unset (or
/// `:memory:`), the session is kept in memory only, rather than in a folder
/// the TypeScript connector would pick (`./auth`) relative to wherever the
/// process happens to start.
pub fn session_db(env_dir: Option<String>) -> SessionDb {
    match env_dir.as_deref().filter(|d| !d.is_empty()) {
        None | Some(":memory:") => SessionDb::Memory,
        Some(dir) => SessionDb::File(Path::new(dir).join("auth.sqlite3")),
    }
}

#[derive(Debug, Clone)]
pub struct Settings {
    pub input_queue: Option<String>,
    pub output_queue: Option<String>,
    pub session_db: SessionDb,
    pub use_pairing_code: bool,
    pub phone_number: Option<String>,
    pub whatsapp_version: Option<String>,
    pub socket_url: Option<String>,
    pub sqs: AwsService,
    pub s3: Option<S3Settings>,
    pub http_port: Option<u16>,
    pub http_host: String,
    /// `METRICS_PORT`: serve Prometheus metrics there (Rust-only).
    pub metrics_port: Option<u16>,
    pub metrics_host: String,
    pub auth_token: Option<String>,
    pub log_level: String,
    /// `DECRYPT_ADDONS=true` (Rust-only, default off): decrypt the add-ons
    /// that use a message's secret, and Meta AI replies, as upstream 7.3.1
    /// always does (`baileys_rs::socket::Config::decrypt_addons`).
    pub decrypt_addons: bool,
    /// `GROUP_HISTORY` (Rust-only, on unless exactly `false`; default off before 2026-12-27): receive the recent
    /// messages a member's phone shares when it adds this account to a group,
    /// and publish them as `messaging-history.set`, as upstream 7.3.1 with
    /// `autoImportGroupHistory` does (`baileys_rs::socket::Config::
    /// receive_group_history` and `auto_import_group_history`).
    pub group_history: bool,
    /// `STATUS_SESSIONS` (Rust-only, default off): `true` decrypts statuses
    /// marked `session_scope="status"` on their own status session, as
    /// upstream 7.3.1 does by default (receiver mode); `forced` uses the
    /// status session for every status (`baileys_rs::socket::Config::
    /// status_session_mode`). Anything else leaves it off.
    pub status_sessions: baileys_rs::messages::status::StatusSessionMode,
    /// `STATUS_STANZAS` (Rust-only, on unless exactly `false`; default off before 2026-12-27): answer and key status
    /// stanzas as upstream 7.3.1 does (`baileys_rs::socket::Config::
    /// status_stanzas`).
    pub status_stanzas: bool,
    /// `GROUP_ADMIN_REPORTS` (Rust-only, on unless exactly `false`; default off before 2026-12-27): publish a
    /// group's admin-reports setting change as `groups.update` with
    /// `allowAdminReports`, as upstream 7.3.0 does
    /// (`baileys_rs::socket::Config::group_admin_reports`).
    pub group_admin_reports: bool,
    /// `STREAMING_SIDECAR=true` (Rust-only, default off): compute the
    /// streaming sidecar of sent video and audio, as upstream 7.3.0 does
    /// (`baileys_rs::socket::Config::streaming_sidecar`).
    pub streaming_sidecar: bool,
    /// `RETRY_MISSING_PRE_KEY` (Rust-only, on unless exactly `false`; default off before 2026-12-27): ask for a
    /// resend of a handshake whose one-time pre-key is gone, as upstream
    /// does (`baileys_rs::socket::Config::retry_missing_pre_key`).
    pub retry_missing_pre_key: bool,
    /// `CHANNEL_POSTS` (Rust-only, on unless exactly `false`; default off before 2026-12-29): post to channels as
    /// upstream 7.3.1 does (`baileys_rs::socket::Config::channel_posts`).
    pub channel_posts: bool,
    /// `SEND_TO_MISSED_DEVICES=true` (default off): when the server says a
    /// 1:1 send missed devices, send it to them too, as upstream master
    /// #3483 does (`baileys_rs::socket::Config::send_to_missed_devices`).
    pub send_to_missed_devices: bool,
    /// `ROTATE_GROUP_SENDER_KEYS` (on unless exactly `false`; default off
    /// before 2026-12-30): replace our group
    /// sender key when a member who holds it leaves, removes a device or
    /// reinstalls WhatsApp, as upstream master #3298 does
    /// (`baileys_rs::socket::Config::rotate_group_sender_keys`).
    pub rotate_group_sender_keys: bool,
    /// `REPORT_WITHHELD_MESSAGES=true` (default off): publish every message
    /// WhatsApp keeps off linked devices (view-once, Restricted chat, hosted
    /// accounts, bot fanout) as a stub naming the reason, as upstream
    /// master #3271 does
    /// (`baileys_rs::socket::Config::report_withheld_messages`).
    pub report_withheld_messages: bool,
    /// `STATUS_READ_RECEIPTS=true` (default off): send status receipts as
    /// WhatsApp Web does, as upstream master #3279 does
    /// (`baileys_rs::socket::Config::status_read_receipts`).
    pub status_read_receipts: bool,
    /// `RECEIPT_FIELDS_BY_STATUS=true` (default off): group and status
    /// receipts name their time by status as upstream master ad4b9dd9 does
    /// (`playedTimestamp` for a played one, none for a sender one)
    /// (`baileys_rs::socket::Config::receipt_fields_by_status`).
    pub receipt_fields_by_status: bool,
    /// `STATUS_REACTIONS_PAIRWISE=true` (Rust-only, default off): send
    /// reactions to statuses pairwise to the poster, as upstream 7.3.1 does
    /// (`baileys_rs::socket::Config::pairwise_status_reactions`).
    pub status_reactions_pairwise: bool,
    /// `SOUND_STICKER_FORWARDS=true` (Rust-only, default off): forward and
    /// quote stickers with sound as upstream 7.3.1 does
    /// (`baileys_rs::socket::Config::sound_sticker_forwards`).
    pub sound_sticker_forwards: bool,
    /// `RELINK_ON_LOGOUT=true` (Rust-only, default off): when the server logs
    /// the device out (401), forget the pairing (keeping a backup of the old
    /// database and the durable inbox) and link a new device, instead of
    /// stopping.
    pub relink_on_logout: bool,
    /// `RELINK_WINDOW` (minutes, default 30; relink mode only): how long QR
    /// codes are offered while no device is linked before the connector
    /// publishes `pairing_paused` and waits for a `relink` command.
    pub relink_window: std::time::Duration,
    /// `RECONNECT_POLICY` (Rust-only): `fixed` (default) or `upstream`.
    pub reconnect_policy: crate::lifecycle::ReconnectPolicy,
}

/// A boolean setting such as `DECRYPT_ADDONS`: on only for `true`, as the
/// connector reads `USE_PAIRING_CODE` and `S3_FORCE_PATH_STYLE`.
pub fn enabled(value: Option<&str>) -> bool {
    value == Some("true")
}

/// On unless the value is exactly `false` (switches that are on by default).
pub fn enabled_unless_false(value: Option<&str>) -> bool {
    value != Some("false")
}

/// `STATUS_SESSIONS`: `true` is upstream's receiver mode, `forced` its
/// forced mode; anything else (unset included) is off.
pub fn status_session_mode(value: Option<&str>) -> baileys_rs::messages::status::StatusSessionMode {
    use baileys_rs::messages::status::StatusSessionMode;
    match value {
        Some("true") => StatusSessionMode::Receiver,
        Some("forced") => StatusSessionMode::Forced,
        _ => StatusSessionMode::Disabled,
    }
}

/// `RELINK_WINDOW` in whole minutes; unset, unparsable or not above 0 gives
/// the default of 30 minutes.
pub fn relink_window(value: Option<&str>) -> std::time::Duration {
    value
        .and_then(parse_int)
        .and_then(|minutes| u64::try_from(minutes).ok())
        .filter(|minutes| *minutes > 0)
        .map_or(crate::lifecycle::DEFAULT_RELINK_WINDOW, |minutes| {
            std::time::Duration::from_secs(minutes * 60)
        })
}

impl Settings {
    /// Fails only on an `AUTH_TOKEN` that is set but empty.
    pub fn from_env() -> Result<Self, String> {
        let aws_region = var("AWS_REGION");
        let aws_key = var("AWS_ACCESS_KEY_ID");
        let aws_secret = var("AWS_SECRET_ACCESS_KEY");
        let sqs = AwsService {
            region: var("SQS_REGION")
                .or(aws_region.clone())
                .unwrap_or_else(|| "us-east-1".into()),
            endpoint_url: var("SQS_ENDPOINT_URL").or_else(|| var("AWS_ENDPOINT_URL")),
            access_key_id: var("SQS_ACCESS_KEY_ID").or(aws_key.clone()),
            secret_access_key: var("SQS_SECRET_ACCESS_KEY").or(aws_secret.clone()),
        };
        let s3_endpoint = var("S3_ENDPOINT_URL");
        let s3 = var("S3_BUCKET").map(|bucket| S3Settings {
            bucket,
            prefix: {
                let prefix = var("S3_PREFIX").unwrap_or_else(|| "baileys-sqs/media".into());
                prefix.strip_suffix('/').unwrap_or(&prefix).to_owned()
            },
            force_path_style: var("S3_FORCE_PATH_STYLE").as_deref() == Some("true")
                || s3_endpoint.is_some(),
            public_url: var("S3_PUBLIC_URL"),
            url_expiration_seconds: var("S3_URL_EXPIRATION_SECONDS")
                .as_deref()
                .and_then(parse_int)
                .and_then(|n| u64::try_from(n).ok())
                .unwrap_or(604_800),
            service: AwsService {
                region: var("S3_REGION")
                    .or(aws_region)
                    .unwrap_or_else(|| "us-east-1".into()),
                endpoint_url: s3_endpoint,
                access_key_id: var("S3_ACCESS_KEY_ID").or(aws_key),
                secret_access_key: var("S3_SECRET_ACCESS_KEY").or(aws_secret),
            },
        });
        Ok(Self {
            input_queue: var("INPUT_QUEUE"),
            output_queue: var("OUTPUT_QUEUE"),
            session_db: session_db(var("SESSION_DIR")),
            use_pairing_code: var("USE_PAIRING_CODE").as_deref() == Some("true"),
            phone_number: var("PHONE_NUMBER"),
            whatsapp_version: var("WHATSAPP_VERSION"),
            socket_url: var("SOCKET_URL"),
            sqs,
            s3,
            http_port: var("PORT")
                .as_deref()
                .and_then(parse_int)
                .and_then(|n| u16::try_from(n).ok())
                .filter(|n| *n != 0),
            metrics_port: var("METRICS_PORT")
                .as_deref()
                .and_then(|p| p.trim().parse().ok()),
            metrics_host: var("METRICS_HOST").unwrap_or_else(|| "0.0.0.0".into()),
            http_host: var("HTTP_HOST").unwrap_or_else(|| "0.0.0.0".into()),
            auth_token: auth_token(std::env::var_os("AUTH_TOKEN"))?,
            log_level: var("LOG_LEVEL").unwrap_or_else(|| "debug".into()),
            decrypt_addons: enabled(var("DECRYPT_ADDONS").as_deref()),
            group_history: enabled_unless_false(var("GROUP_HISTORY").as_deref()),
            status_sessions: status_session_mode(var("STATUS_SESSIONS").as_deref()),
            status_stanzas: enabled_unless_false(var("STATUS_STANZAS").as_deref()),
            group_admin_reports: enabled_unless_false(var("GROUP_ADMIN_REPORTS").as_deref()),
            streaming_sidecar: enabled(var("STREAMING_SIDECAR").as_deref()),
            retry_missing_pre_key: enabled_unless_false(var("RETRY_MISSING_PRE_KEY").as_deref()),
            channel_posts: enabled_unless_false(var("CHANNEL_POSTS").as_deref()),
            send_to_missed_devices: enabled(var("SEND_TO_MISSED_DEVICES").as_deref()),
            rotate_group_sender_keys: enabled_unless_false(
                var("ROTATE_GROUP_SENDER_KEYS").as_deref(),
            ),
            report_withheld_messages: enabled(var("REPORT_WITHHELD_MESSAGES").as_deref()),
            status_read_receipts: enabled(var("STATUS_READ_RECEIPTS").as_deref()),
            receipt_fields_by_status: enabled(var("RECEIPT_FIELDS_BY_STATUS").as_deref()),
            status_reactions_pairwise: enabled(var("STATUS_REACTIONS_PAIRWISE").as_deref()),
            sound_sticker_forwards: enabled(var("SOUND_STICKER_FORWARDS").as_deref()),
            relink_on_logout: enabled(var("RELINK_ON_LOGOUT").as_deref()),
            relink_window: relink_window(var("RELINK_WINDOW").as_deref()),
            reconnect_policy: crate::lifecycle::ReconnectPolicy::from_env(
                var("RECONNECT_POLICY").as_deref(),
            ),
        })
    }
}

/// Map pino level names onto a tracing filter. As the pino logger covers
/// only the connector and Baileys, the level applies to the connector and
/// baileys-rs; other crates (the AWS SDK, HTTP and TLS) log warnings and
/// errors only, unless the level is stricter.
pub fn log_filter(level: &str) -> String {
    let level = match level {
        "fatal" => "error",
        "silent" => "off",
        other => other,
    };
    match level {
        "trace" | "debug" | "info" => format!("warn,baileys_sqs={level},baileys_rs={level}"),
        other => other.into(),
    }
}

#[cfg(test)]
mod tests {
    #[test]
    fn default_on_switches_are_off_only_for_false() {
        use super::enabled_unless_false as on;
        assert!(on(None));
        assert!(on(Some("true")));
        assert!(on(Some("")));
        assert!(on(Some("FALSE")));
        assert!(!on(Some("false")));
    }

    use super::{SessionDb, parse_int, session_db};
    use std::path::Path;

    #[test]
    fn the_session_database_is_in_session_dir() {
        let file = |p: &str| SessionDb::File(p.into());
        assert_eq!(session_db(None), SessionDb::Memory);
        assert_eq!(session_db(Some(String::new())), SessionDb::Memory);
        assert_eq!(
            session_db(Some("/session".into())),
            file("/session/auth.sqlite3")
        );
        assert_eq!(session_db(Some(":memory:".into())), SessionDb::Memory);
        assert_eq!(
            file("/session/auth.sqlite3").folder(),
            Some(Path::new("/session"))
        );
        assert_eq!(file("auth.sqlite3").folder(), Some(Path::new(".")));
        assert_eq!(SessionDb::Memory.folder(), None);
    }

    #[test]
    fn log_levels_cover_the_connector_and_the_library() {
        use super::log_filter;
        assert_eq!(
            log_filter("debug"),
            "warn,baileys_sqs=debug,baileys_rs=debug"
        );
        assert_eq!(log_filter("error"), "error");
        assert_eq!(log_filter("fatal"), "error");
        assert_eq!(log_filter("silent"), "off");
    }

    #[test]
    fn an_empty_auth_token_is_an_error_and_an_unset_one_means_no_auth() {
        use super::auth_token;
        assert_eq!(auth_token(None), Ok(None));
        assert!(auth_token(Some("".into())).is_err());
        assert_eq!(auth_token(Some("s3cret".into())), Ok(Some("s3cret".into())));
    }

    #[test]
    fn decrypt_addons_is_on_only_for_true() {
        use super::enabled;
        assert!(enabled(Some("true")));
        assert!(!enabled(None));
        assert!(!enabled(Some("false")));
        assert!(!enabled(Some("1")));
        assert!(!enabled(Some("TRUE")));
    }

    #[test]
    fn the_relink_window_is_in_minutes_and_defaults_to_30() {
        use super::relink_window;
        use std::time::Duration;
        assert_eq!(relink_window(None), Duration::from_secs(1800));
        assert_eq!(relink_window(Some("10")), Duration::from_secs(600));
        assert_eq!(relink_window(Some("0")), Duration::from_secs(1800));
        assert_eq!(relink_window(Some("-5")), Duration::from_secs(1800));
        assert_eq!(relink_window(Some("soon")), Duration::from_secs(1800));
    }

    #[test]
    fn parse_int_reads_a_decimal_prefix() {
        assert_eq!(parse_int(" 3000abc"), Some(3000));
        assert_eq!(parse_int("-5"), Some(-5));
        assert_eq!(parse_int("x"), None);
    }
}
