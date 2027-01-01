//! Account and contacts notifications of upstream v7.4.0 (#3397,
//! `Utils/account-notifications.ts` and `Utils/login-failure.ts`): the
//! default disappearing timer, WhatsApp's notices to the account, number and
//! LID changes, and why a login was refused.
use crate::binary::BinaryNode;
use indexmap::IndexMap;
use serde::Serialize;

/// A whole number from an attribute, or `None` when it is missing or
/// malformed; zero is a value (upstream `readInt`: `Number(value)` that is a
/// safe integer and not negative).
pub fn read_int(value: Option<&str>) -> Option<u64> {
    let value = value.filter(|v| !v.is_empty())?;
    let parsed = crate::privacy::number(value);
    (parsed.fract() == 0.0 && (0.0..=9_007_199_254_740_991.0).contains(&parsed))
        .then_some(parsed as u64)
}

/// The account's timer for new chats, as an `account_sync` notification or
/// the `disappearing_mode` query gives it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DefaultDisappearingMode {
    pub duration: u64,
    pub timestamp: u64,
}

/// Reads the timer, or `None` when the node only says that it changed
/// (upstream `parseDisappearingMode`).
pub fn parse_disappearing_mode(node: Option<&BinaryNode>) -> Option<DefaultDisappearingMode> {
    let node = node?;
    let duration = read_int(node.attrs.get("duration").map(String::as_str))?;
    let timestamp = read_int(node.attrs.get("t").map(String::as_str))?;
    Some(DefaultDisappearingMode {
        duration,
        timestamp,
    })
}

/// The stored timer for `mode`, or `None` when the credentials already have
/// it or a newer one (upstream `withDisappearingMode`). A duration past
/// `u32::MAX` has no stored form, as before.
pub fn with_disappearing_mode(
    current: Option<&crate::auth::DisappearingMode>,
    mode: DefaultDisappearingMode,
) -> Option<crate::auth::DisappearingMode> {
    if let Some(current) = current
        && let Some(current_timestamp) = current.ephemeral_setting_timestamp
    {
        let current_timestamp = current_timestamp as f64;
        let timestamp = mode.timestamp as f64;
        let is_same = current_timestamp == timestamp
            && current.ephemeral_expiration.map(u64::from) == Some(mode.duration);
        if is_same || current_timestamp > timestamp {
            return None;
        }
    }
    Some(crate::auth::DisappearingMode {
        ephemeral_expiration: u32::try_from(mode.duration).ok(),
        ephemeral_setting_timestamp: i64::try_from(mode.timestamp).ok(),
    })
}

/// WhatsApp's stage of a notice the person accepted
/// (`AccountNoticeStage.ACCEPTED`).
pub const NOTICE_STAGE_ACCEPTED: u64 = 5;

/// A notice from WhatsApp to the account, such as new terms, whose state
/// changed on another device (`account.notice`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AccountNotice {
    pub id: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub accepted: Option<bool>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stage: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<u64>,
}

fn non_empty<'a>(node: &'a BinaryNode, name: &str) -> Option<&'a str> {
    node.attrs
        .get(name)
        .map(String::as_str)
        .filter(|v| !v.is_empty())
}

/// Reads the `<notice>` or `<tos>` of an `account_sync` notification
/// (upstream `parseAccountNotices`, WAWebHandleAccountSyncNotification).
pub fn parse_account_notices(child: &BinaryNode) -> Vec<AccountNotice> {
    if child.tag == "tos" {
        return child
            .children("notice")
            .filter_map(|notice| {
                Some(AccountNotice {
                    id: non_empty(notice, "id")?.to_owned(),
                    accepted: Some(notice.attrs.get("state").is_none_or(|s| s != "false")),
                    stage: None,
                    version: None,
                    timestamp: None,
                })
            })
            .collect();
    }
    let Some(id) = non_empty(child, "id") else {
        return vec![];
    };
    let stage = read_int(child.attrs.get("stage").map(String::as_str));
    vec![AccountNotice {
        id: id.to_owned(),
        accepted: stage.map(|stage| stage == NOTICE_STAGE_ACCEPTED),
        stage,
        version: non_empty(child, "version").map(str::to_owned),
        timestamp: read_int(child.attrs.get("t").map(String::as_str)),
    }]
}

/// A notice that applies to the account (`fetchAccountDisclosures`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct AccountDisclosure {
    pub id: String,
    #[serde(rename = "type", skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub stage: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<u64>,
}

/// Reads the answer to `<get_user_disclosures>` (upstream
/// `parseAccountDisclosures`, WASmaxUserNoticeGetDisclosuresRPC).
pub fn parse_account_disclosures(reply: &BinaryNode) -> Vec<AccountDisclosure> {
    reply
        .children("notice")
        .filter_map(|notice| {
            Some(AccountDisclosure {
                id: non_empty(notice, "id")?.to_owned(),
                kind: non_empty(notice, "type").map(str::to_owned),
                stage: read_int(notice.attrs.get("stage").map(String::as_str)),
                version: non_empty(notice, "version").map(str::to_owned),
                timestamp: read_int(notice.attrs.get("t").map(String::as_str)),
            })
        })
        .collect()
}

/// The `<get_user_disclosures>` query, asked at `now` in Unix seconds.
pub fn account_disclosures_query(now: u64) -> BinaryNode {
    BinaryNode::new("iq")
        .attr("xmlns", "tos")
        .attr("to", crate::jid::S_WHATSAPP_NET)
        .attr("type", "get")
        .with_content(crate::binary::NodeContent::Children(vec![
            BinaryNode::new("get_user_disclosures").attr("t", now.to_string()),
        ]))
}

/// The query for the account's default disappearing timer.
pub fn default_disappearing_mode_fetch() -> BinaryNode {
    BinaryNode::new("iq")
        .attr("xmlns", "disappearing_mode")
        .attr("to", crate::jid::S_WHATSAPP_NET)
        .attr("type", "get")
}

/// Someone changed their phone number (`contacts.number-change`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct NumberChange {
    pub old_jid: String,
    pub new_jid: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub old_lid: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub new_lid: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<u64>,
}

fn normalized(node: &BinaryNode, name: &str) -> String {
    node.attrs
        .get(name)
        .map(|v| crate::jid::normalized_user(v))
        .unwrap_or_default()
}

/// Upstream's `isPnUser || isHostedPnUser`.
fn is_pn(jid: &str) -> bool {
    jid.ends_with("@s.whatsapp.net") || jid.ends_with("@hosted")
}

/// Upstream's `isLidUser`.
pub fn is_lid(jid: &str) -> bool {
    jid.ends_with("@lid")
}

/// Reads the `<modify>` of a contacts notification, or `None` when a phone
/// number is missing or malformed (upstream `parseNumberChange`).
pub fn parse_number_change(modify: &BinaryNode, t: Option<&str>) -> Option<NumberChange> {
    let old_jid = normalized(modify, "old");
    let new_jid = normalized(modify, "new");
    if !is_pn(&old_jid) || !is_pn(&new_jid) {
        return None;
    }
    let old_lid = normalized(modify, "old_lid");
    let new_lid = normalized(modify, "new_lid");
    Some(NumberChange {
        old_jid,
        new_jid,
        old_lid: is_lid(&old_lid).then_some(old_lid),
        new_lid: is_lid(&new_lid).then_some(new_lid),
        timestamp: read_int(t),
    })
}

/// What a `contacts` notification asks for (WAWebHandleContactNotification).
#[derive(Debug, Clone, PartialEq)]
pub enum ContactsNotification {
    /// A `<modify>`: a number change, or `None` when it could not be read.
    NumberChange(Option<NumberChange>),
    /// An `<update jid>`: the contact's picture and About changed.
    Updated(String),
    /// A `<sync>`: look the contacts up again, `after` this time if given.
    SyncRequest { after: Option<f64> },
    /// Nothing to do.
    None,
}

/// Reads a `contacts` notification in upstream's order: `<modify>`, then
/// `<update>` with a JID, then `<sync>`.
pub fn parse_contacts_notification(node: &BinaryNode) -> ContactsNotification {
    if let Some(modify) = node.child("modify") {
        return ContactsNotification::NumberChange(parse_number_change(
            modify,
            node.attrs.get("t").map(String::as_str),
        ));
    }
    let updated = node
        .child("update")
        .map(|update| normalized(update, "jid"))
        .unwrap_or_default();
    if !updated.is_empty() {
        return ContactsNotification::Updated(updated);
    }
    if let Some(sync) = node.child("sync") {
        // Number(sync.attrs.after): a missing attribute is NaN.
        let after = sync
            .attrs
            .get("after")
            .map_or(f64::NAN, |v| crate::privacy::number(v));
        return ContactsNotification::SyncRequest {
            after: (after > 0.0).then_some(after),
        };
    }
    ContactsNotification::None
}

/// The pairs a number change stores: the new LID with the new number, and
/// the old LID with the old number when the LID changed too, first.
pub fn number_change_pairs(change: &NumberChange) -> Vec<crate::signal::mapping::Mapping> {
    let (Some(old_lid), Some(new_lid)) = (&change.old_lid, &change.new_lid) else {
        return vec![];
    };
    let mut pairs = vec![crate::signal::mapping::Mapping {
        lid: new_lid.clone(),
        pn: change.new_jid.clone(),
    }];
    if old_lid != new_lid {
        pairs.insert(
            0,
            crate::signal::mapping::Mapping {
                lid: old_lid.clone(),
                pn: change.old_jid.clone(),
            },
        );
    }
    pairs
}

/// Someone got a new LID (`contacts.lid-change`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct LidChange {
    pub old_lid: String,
    pub new_lid: String,
}

/// A least-recently-used map of a fixed size (upstream `OnDemandLRU`).
#[derive(Debug)]
struct Lru<V> {
    max: usize,
    entries: IndexMap<String, V>,
}

impl<V: Copy> Lru<V> {
    fn new(max: usize) -> Self {
        Self {
            max,
            entries: IndexMap::new(),
        }
    }
    fn get(&mut self, key: &str) -> Option<V> {
        let index = self.entries.get_index_of(key)?;
        let last = self.entries.len() - 1;
        self.entries.move_index(index, last);
        self.entries.get_index(last).map(|(_, v)| *v)
    }
    fn has(&self, key: &str) -> bool {
        self.entries.contains_key(key)
    }
    fn set(&mut self, key: String, value: V) {
        self.entries.shift_remove(&key);
        self.entries.insert(key, value);
        while self.entries.len() > self.max {
            self.entries.shift_remove_index(0);
        }
    }
}

/// The check that lets a change of an address through once, and never after
/// a newer change of an address in it (upstream `makeAddressChangeFilter`).
/// The server can send a notification again, and an old one must not undo
/// what came later. It remembers the last changes of one socket only.
#[derive(Debug)]
pub struct AddressChangeFilter {
    last_changes: Lru<f64>,
    handled: Lru<()>,
}

/// A change the filter let through, to mark as handled once it is.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Accepted(String);

impl Default for AddressChangeFilter {
    fn default() -> Self {
        Self {
            last_changes: Lru::new(8192),
            handled: Lru::new(2048),
        }
    }
}

impl AddressChangeFilter {
    /// `None` for a change to ignore. Otherwise the change to pass to
    /// [`Self::mark_handled`] once it is handled: until then the same change
    /// is let through again.
    pub fn accept(
        &mut self,
        from: &str,
        to: &str,
        timestamp: Option<f64>,
        other: &[Option<&str>],
    ) -> Option<Accepted> {
        let timestamp = timestamp.unwrap_or(0.0);
        // Any one-to-one text of the number will do: the key is only
        // compared with keys this filter made.
        let change = format!("{from}>{to}@{timestamp:?}");
        let addresses: Vec<&str> = [Some(from), Some(to)]
            .into_iter()
            .chain(other.iter().copied())
            .flatten()
            .collect();
        if self.handled.has(&change)
            || addresses
                .iter()
                .any(|address| timestamp < self.last_changes.get(address).unwrap_or(0.0))
        {
            return None;
        }
        for address in addresses {
            self.last_changes.set(address.to_owned(), timestamp);
        }
        Some(Accepted(change))
    }
    pub fn mark_handled(&mut self, change: Accepted) {
        self.handled.set(change.0, ());
    }
}

/// Upstream v7.4.0's number change handling (`handleContactsNotification`,
/// #3397): the change to publish as `contacts.number-change`, or `None` when
/// an address is ignored or the filter holds it back. Its pairs are learned
/// with `learn`, tried twice; only when they are stored (or there are none)
/// is the change marked as handled, so a later copy stores them.
pub async fn number_change<F, Fut, E>(
    filter: &std::sync::Mutex<AddressChangeFilter>,
    change: NumberChange,
    ignored: impl Fn(&str) -> bool,
    mut learn: F,
) -> Option<NumberChange>
where
    F: FnMut(Vec<crate::signal::mapping::Mapping>) -> Fut,
    Fut: std::future::Future<Output = Result<(), E>>,
    E: std::fmt::Debug,
{
    let addresses = [
        Some(&change.old_jid),
        Some(&change.new_jid),
        change.old_lid.as_ref(),
        change.new_lid.as_ref(),
    ];
    if addresses.iter().flatten().any(|jid| ignored(jid)) {
        return None;
    }
    let lock = || filter.lock().unwrap_or_else(|e| e.into_inner());
    // Before the mapping, which moves sessions too.
    let accepted = lock().accept(
        &change.old_jid,
        &change.new_jid,
        change.timestamp.map(|t| t as f64),
        &[change.old_lid.as_deref(), change.new_lid.as_deref()],
    );
    let Some(accepted) = accepted else {
        tracing::debug!(
            old_jid = %change.old_jid,
            new_jid = %change.new_jid,
            timestamp = ?change.timestamp,
            "ignoring a number change that is a duplicate or older than the last one"
        );
        return None;
    };
    let pairs = number_change_pairs(&change);
    let handled = pairs.is_empty() || {
        // The session can have moved before a write fails, so try again. If
        // that fails too, the change isn't marked as handled, and the next
        // copy of it stores the pairs.
        let result = match learn(pairs.clone()).await {
            Ok(()) => Ok(()),
            Err(_) => learn(pairs).await,
        };
        match result {
            Ok(()) => true,
            Err(error) => {
                tracing::warn!(
                    ?error,
                    "failed to store the LID mappings of a number change"
                );
                false
            }
        }
    };
    if handled {
        lock().mark_handled(accepted);
    }
    Some(change)
}

/// Upstream v7.4.0's `handleLidChangeNotification` (#3397,
/// WAWebMexLidChangeNotificationHandler): the change to publish as
/// `contacts.lid-change`, or `None`. No session or phone number moves over.
/// `t` is the notification's attribute.
pub fn lid_change(
    filter: &mut AddressChangeFilter,
    change: Option<LidChange>,
    t: Option<&str>,
    ignored: impl Fn(&str) -> bool,
) -> Option<LidChange> {
    let Some(change) = change else {
        tracing::warn!("ignoring a LID change without two different LIDs");
        return None;
    };
    if ignored(&change.old_lid) || ignored(&change.new_lid) {
        return None;
    }
    // Number(t) || undefined
    let timestamp = t
        .map(crate::privacy::number)
        .filter(|t| *t != 0.0 && !t.is_nan());
    let Some(accepted) = filter.accept(&change.old_lid, &change.new_lid, timestamp, &[]) else {
        tracing::debug!(
            old_lid = %change.old_lid,
            new_lid = %change.new_lid,
            "ignoring a LID change that is a duplicate or older than the last one"
        );
        return None;
    };
    filter.mark_handled(accepted);
    Some(change)
}

/// Reads the `xwa2_notify_lid_change` of a MEX `LidChangeNotification`, or
/// `None` without two different LIDs.
pub fn parse_lid_change(data: &serde_json::Value) -> Option<LidChange> {
    let payload = data.get("xwa2_notify_lid_change");
    let read = |name: &str| {
        payload
            .and_then(|p| p.get(name))
            .and_then(serde_json::Value::as_str)
            .map(crate::jid::normalized_user)
            .unwrap_or_default()
    };
    let (old_lid, new_lid) = (read("old"), read("new"));
    (is_lid(&old_lid) && is_lid(&new_lid) && old_lid != new_lid)
        .then_some(LidChange { old_lid, new_lid })
}

/// Why WhatsApp refused a login (upstream `LoginFailureKind`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "kebab-case")]
pub enum LoginFailureKind {
    LoggedOut,
    TemporarilyBanned,
    Locked,
    Banned,
    ClientOutdated,
    BadClient,
    ServerError,
    Unknown,
}

/// What WhatsApp said when it refused a login (upstream `LoginFailure`).
#[derive(Debug, Clone, PartialEq)]
pub struct LoginFailure {
    pub kind: LoginFailureKind,
    /// WhatsApp's number for the reason (`Number(reason) || 500`).
    pub reason: f64,
    pub code: Option<String>,
    /// When a temporary ban ends, in Unix milliseconds, counted from when the
    /// failure arrived.
    pub expires_at_ms: Option<f64>,
    pub message: Option<String>,
    pub url: Option<String>,
    pub notice_title: Option<String>,
    pub notice_text: Option<String>,
}

impl LoginFailure {
    /// Upstream's JSON of the value; `expiresAt` is a `Date`, so an ISO
    /// string of the whole milliseconds (`iso_date`).
    pub fn to_json(&self, iso_date: impl Fn(i64) -> String) -> serde_json::Value {
        let mut value = serde_json::json!({
            "kind": self.kind,
            "reason": crate::proto_json::js_number(self.reason),
        });
        let fields = [
            ("code", &self.code),
            ("message", &self.message),
            ("url", &self.url),
            ("noticeTitle", &self.notice_title),
            ("noticeText", &self.notice_text),
        ];
        for (name, field) in fields {
            if let Some(field) = field {
                value[name] = field.clone().into();
            }
        }
        if let Some(ms) = self.expires_at_ms {
            value["expiresAt"] = iso_date(ms.trunc() as i64).into();
        }
        value
    }
}

/// Reads a `<failure>` node, which WhatsApp sends instead of `<success>`, at
/// `now_ms` (upstream `parseLoginFailure`, WASmaxLoginFailureRPC).
pub fn parse_login_failure(node: &BinaryNode, now_ms: f64) -> LoginFailure {
    let attr = |name: &str| non_empty(node, name).map(str::to_owned);
    // Number(attrs.reason) || 500
    let reason = node
        .attrs
        .get("reason")
        .map_or(f64::NAN, |v| crate::privacy::number(v));
    let reason = if reason.is_nan() || reason == 0.0 {
        500.0
    } else {
        reason
    };
    let kind = match reason as i64 {
        _ if reason.fract() != 0.0 || !reason.is_finite() => LoginFailureKind::Unknown,
        400 | 500 | 501 | 503 => LoginFailureKind::ServerError,
        401 => LoginFailureKind::LoggedOut,
        402 => LoginFailureKind::TemporarilyBanned,
        403 => LoginFailureKind::Locked,
        405 => LoginFailureKind::ClientOutdated,
        406 => LoginFailureKind::Banned,
        409 => LoginFailureKind::BadClient,
        _ => LoginFailureKind::Unknown,
    };
    let ban_seconds = match attr("expire") {
        Some(expire) if reason == 402.0 => crate::privacy::number(&expire),
        _ => f64::NAN,
    };
    LoginFailure {
        kind,
        reason,
        code: attr("code"),
        expires_at_ms: (0.0..1e10)
            .contains(&ban_seconds)
            .then_some(now_ms + ban_seconds * 1000.0),
        message: attr("message"),
        url: attr("url"),
        notice_title: attr("logout_message_header"),
        notice_text: attr("logout_message_subtext"),
    }
}
