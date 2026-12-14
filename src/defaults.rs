//! Protocol constants pinned to the source Baileys checkout.
pub const NOISE_MODE: &[u8; 32] = b"Noise_XX_25519_AESGCM_SHA256\0\0\0\0";
pub const DICT_VERSION: u8 = 3;
pub const NOISE_WA_HEADER: [u8; 4] = [87, 65, 6, DICT_VERSION];
pub const WA_CERT_SERIAL: u32 = 0;
pub const WA_CERT_PUBLIC_KEY: [u8; 32] = [
    0x14, 0x23, 0x75, 0x57, 0x4d, 0x0a, 0x58, 0x71, 0x66, 0xaa, 0xe7, 0x1e, 0xbe, 0x51, 0x64, 0x37,
    0xc4, 0xa2, 0x8b, 0x73, 0xe3, 0x69, 0x5c, 0x6c, 0xe1, 0xf7, 0xf9, 0x54, 0x5d, 0xa8, 0xee, 0x6b,
];
pub const WA_VERSION: [u32; 3] = [2, 3000, 1058448691];
pub const DEFAULT_ORIGIN: &str = "https://web.whatsapp.com";
pub const DEFAULT_WEBSOCKET_URL: &str = "wss://web.whatsapp.com/ws/chat";
pub const MIN_PREKEY_COUNT: u32 = 5;
/// A full batch of one-time pre-keys, WhatsApp Web's `UPLOAD_KEYS_COUNT`.
pub const INITIAL_PREKEY_COUNT: u32 = 812;
/// Stanzas asked for in each `offline_batch` request during the offline
/// catch-up (upstream 7.2.1).
pub const OFFLINE_BATCH_SIZE: u32 = 100;
/// Quiet time after the last offline stanza before the next batch is asked
/// for, as WA Web's WAWebOfflineHandler (upstream 7.2.1).
pub const OFFLINE_BATCH_DEBOUNCE: std::time::Duration = std::time::Duration::from_millis(100);
/// Time callers wait for a pre-key upload, including its retries.
pub const UPLOAD_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
