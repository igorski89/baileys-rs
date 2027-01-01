//! WhatsApp identifiers, including companion devices and LID/hosted domains.
use serde::{Deserialize, Serialize};

pub const S_WHATSAPP_NET: &str = "@s.whatsapp.net";
pub const OFFICIAL_BIZ_JID: &str = "16505361212@c.us";
pub const SERVER_JID: &str = "server@c.us";
pub const PSA_WID: &str = "0@c.us";
pub const STORIES_JID: &str = "status@broadcast";
pub const META_AI_JID: &str = "13135550002@c.us";

/// The device numbers with a fixed meaning (upstream master's `WADeviceId`,
/// #3615). Compare them with a message key's `device` or a JID's device.
pub mod device_id {
    /// The main device of the account, which is the phone.
    pub const PRIMARY: u16 = 0;
    /// The WhatsApp Business Platform, for a business that uses it together
    /// with the WhatsApp Business app.
    pub const COEXISTENCE: u16 = 99;
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Jid {
    pub user: String,
    pub server: String,
    pub device: Option<u16>,
    pub domain_type: u8,
}

impl Jid {
    /// Parse the upstream user[_agent][:device]@server representation.
    pub fn parse(value: &str) -> Option<Self> {
        let (combined, server) = value.split_once('@')?;
        let mut parts = combined.split(':');
        let mut user_agent = parts.next()?.split('_');
        let user = user_agent.next()?.to_owned();
        let agent = user_agent.next().filter(|s| !s.is_empty());
        let device = parts
            .next()
            .filter(|s| !s.is_empty())
            .map(str::parse)
            .transpose()
            .ok()?;
        let domain_type = match server {
            "lid" => 1,
            "hosted" => 128,
            "hosted.lid" => 129,
            _ => agent.map(str::parse).transpose().ok()?.unwrap_or(0),
        };
        Some(Self {
            user,
            server: server.to_owned(),
            device,
            domain_type,
        })
    }

    pub fn normalized(&self) -> String {
        encode(
            &self.user,
            if self.server == "c.us" {
                "s.whatsapp.net"
            } else {
                &self.server
            },
            None,
            None,
        )
    }

    pub fn is_group(&self) -> bool {
        self.server == "g.us"
    }
    pub fn is_broadcast(&self) -> bool {
        self.server == "broadcast"
    }
    pub fn is_status_broadcast(&self) -> bool {
        self.is_broadcast() && self.user == "status"
    }
    pub fn is_newsletter(&self) -> bool {
        self.server == "newsletter"
    }
    pub fn is_pn_user(&self) -> bool {
        self.server == "s.whatsapp.net"
    }
    pub fn is_lid_user(&self) -> bool {
        self.server == "lid"
    }
    pub fn is_hosted_pn_user(&self) -> bool {
        self.server == "hosted"
    }
    pub fn is_hosted_lid_user(&self) -> bool {
        self.server == "hosted.lid"
    }
    pub fn is_meta_ai(&self) -> bool {
        self.server == "bot"
    }
    pub fn is_bot(&self) -> bool {
        self.server == "c.us"
            && self.user.len() == 11
            && ((self.user.starts_with("1313555")
                && self.user[7..].bytes().all(|c| c.is_ascii_digit()))
                || (self.user.starts_with("131655500")
                    && self.user[9..].bytes().all(|c| c.is_ascii_digit())))
    }
}

/// Upstream master's `isBotJid` (`Utils/bot-message.ts`, `WAWebBotUtils` /
/// `Wid.isBot`): any `@bot` JID, and the legacy phone-number bots on `c.us`
/// (upstream's `isJidBot`, which tests all the text before `@`, so a device
/// suffix does not match) or on `s.whatsapp.net` (the user without device).
/// Wider than [`Jid::is_bot`], which only takes `c.us` and ignores the device.
pub fn is_bot_jid(jid: &str) -> bool {
    fn pn_bot(user: &str) -> bool {
        let digits =
            |rest: &str, n: usize| rest.len() == n && rest.bytes().all(|c| c.is_ascii_digit());
        user.strip_prefix("1313555")
            .is_some_and(|rest| digits(rest, 4))
            || user
                .strip_prefix("131655500")
                .is_some_and(|rest| digits(rest, 2))
    }
    if jid.ends_with("@bot") {
        return true;
    }
    let Some((combined, _)) = jid.split_once('@') else {
        return false;
    };
    if jid.ends_with("@c.us") && pn_bot(combined) {
        return true;
    }
    if jid.ends_with("@s.whatsapp.net") {
        let user = combined.split(':').next().unwrap_or("");
        return pn_bot(user.split('_').next().unwrap_or(""));
    }
    false
}

pub fn encode(user: &str, server: &str, device: Option<u16>, agent: Option<u8>) -> String {
    let mut value = user.to_owned();
    if let Some(agent) = agent.filter(|a| *a != 0) {
        value.push_str(&format!("_{agent}"));
    }
    if let Some(device) = device.filter(|d| *d != 0) {
        value.push_str(&format!(":{device}"));
    }
    format!("{value}@{server}")
}

pub fn normalized_user(value: &str) -> String {
    Jid::parse(value)
        .map(|jid| jid.normalized())
        .unwrap_or_default()
}

/// Upstream v7.4.0 `normalizeUserJid` (Utils/user-jid.ts, #3394): a user
/// JID matching `^[1-9]\d*(?::\d+)?@(?:s\.whatsapp\.net|c\.us|lid)$`, without
/// its device (`c.us` becomes `s.whatsapp.net`). Anything else is `None`: a
/// malformed address must never turn into a different recipient.
pub fn normalize_user_jid(jid: &str) -> Option<String> {
    let (left, server) = jid.split_once('@')?;
    let server = match server {
        "s.whatsapp.net" | "c.us" => "s.whatsapp.net",
        "lid" => "lid",
        _ => return None,
    };
    let (user, device) = match left.split_once(':') {
        Some((user, device)) => (user, Some(device)),
        None => (left, None),
    };
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if !digits(user) || user.starts_with('0') || device.is_some_and(|d| !digits(d)) {
        return None;
    }
    Some(format!("{user}@{server}"))
}

/// Upstream v7.4.0 `normalizeStatusPoster` (c005143b): WhatsApp mutes the
/// statuses of a person ([`normalize_user_jid`]) or those posted in a group
/// (any JID ending in `@g.us`, kept as it is).
pub fn normalize_status_poster(jid: &str) -> Option<String> {
    normalize_user_jid(jid).or_else(|| jid.ends_with("@g.us").then(|| jid.to_owned()))
}

pub fn are_same_user(first: &str, second: &str) -> bool {
    Jid::parse(first).map(|j| j.user) == Jid::parse(second).map(|j| j.user)
}

pub fn transfer_device(from: &str, to: &str) -> Option<String> {
    let target = Jid::parse(to)?;
    Some(encode(
        &target.user,
        &target.server,
        Jid::parse(from).and_then(|j| j.device),
        None,
    ))
}
