use crate::crypto::{parse_secret, sha256};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};
use std::time::Instant;

pub const VERSION: &str = "1.0.0";
pub const PORT_MODE_BASE: u8 = 10;
pub const PROFILE_MODE_BASE: u8 = 20;
pub const USER_MODE: u8 = 100;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UserEntry {
    pub slot: u16,
    pub label: String,
    pub secret_hex: String,
    pub revoked: bool,
    pub created_at: u64,
}

#[derive(Debug, Clone)]
pub struct OperatorProfile {
    pub id: &'static str,
    pub mode: u8,
    pub label: &'static str,
    pub summary: &'static str,
    pub carrier: &'static str,
    pub ws_batch: usize,
    pub ws_high_water: usize,
    pub lane_batch: usize,
    pub lane_high_water: usize,
    pub https_up_batch: usize,
    pub ws_init_retries: u8,
    pub lane_open_timeout_ms: u64,
    pub idle_timeout_ms: u64,
}

pub const OPERATOR_PROFILES: &[OperatorProfile] = &[
    OperatorProfile {
        id: "fast",
        mode: PROFILE_MODE_BASE,
        label: "Fast (Home / Wi-Fi)",
        summary: "Multi-channel WebSocket lanes with 1 MiB batches for maximum speed.",
        carrier: "websocket-lanes",
        ws_batch: 524_288,
        ws_high_water: 1_048_576,
        lane_batch: 1_048_576,
        lane_high_water: 2_097_152,
        https_up_batch: 262_144,
        ws_init_retries: 2,
        lane_open_timeout_ms: 7500,
        idle_timeout_ms: 60_000,
    },
    OperatorProfile {
        id: "mobile-mux",
        mode: PROFILE_MODE_BASE + 1,
        label: "Mobile Single-Channel (Mux)",
        summary: "Single multiplexed WebSocket with adaptive 32 KiB upload pacing.",
        carrier: "websocket",
        ws_batch: 32_768,
        ws_high_water: 131_072,
        lane_batch: 65_536,
        lane_high_water: 262_144,
        https_up_batch: 65_536,
        ws_init_retries: 4,
        lane_open_timeout_ms: 5500,
        idle_timeout_ms: 75_000,
    },
    OperatorProfile {
        id: "mobile-lanes",
        mode: PROFILE_MODE_BASE + 2,
        label: "Mobile Multi-Channel (Lanes)",
        summary: "WebSocket lanes with 64 KiB upload chunks and fast mux fallback.",
        carrier: "websocket-lanes",
        ws_batch: 32_768,
        ws_high_water: 131_072,
        lane_batch: 65_536,
        lane_high_water: 262_144,
        https_up_batch: 65_536,
        ws_init_retries: 4,
        lane_open_timeout_ms: 5500,
        idle_timeout_ms: 75_000,
    },
    OperatorProfile {
        id: "https-native",
        mode: PROFILE_MODE_BASE + 3,
        label: "HTTPS Long-Polling (Native)",
        summary: "Pure HTTPS transport handled natively in RAM — no Durable Objects needed!",
        carrier: "https",
        ws_batch: 65_536,
        ws_high_water: 262_144,
        lane_batch: 131_072,
        lane_high_water: 524_288,
        https_up_batch: 131_072,
        ws_init_retries: 3,
        lane_open_timeout_ms: 7000,
        idle_timeout_ms: 75_000,
    },
];

pub struct DcAddresses {
    pub ipv4: &'static [&'static str],
    pub ipv6: &'static [&'static str],
}

pub fn telegram_dc(dc_id: i16) -> Option<DcAddresses> {
    match dc_id.unsigned_abs() {
        1 => Some(DcAddresses {
            ipv4: &["149.154.175.50", "149.154.175.53", "149.154.175.54"],
            ipv6: &["2001:b28:f23d:f001::a"],
        }),
        2 => Some(DcAddresses {
            ipv4: &["149.154.167.51", "149.154.167.50", "149.154.167.40", "149.154.167.41"],
            ipv6: &["2001:67c:4e8:f002::a"],
        }),
        3 => Some(DcAddresses {
            ipv4: &["149.154.175.100", "149.154.175.101"],
            ipv6: &["2001:b28:f23d:f003::a"],
        }),
        4 => Some(DcAddresses {
            ipv4: &["149.154.167.91", "149.154.167.92", "149.154.167.90"],
            ipv6: &["2001:67c:4e8:f004::a"],
        }),
        5 => Some(DcAddresses {
            ipv4: &["91.108.56.156", "91.108.56.165", "91.108.56.170"],
            ipv6: &["2001:b28:f23f:f005::a"],
        }),
        203 => Some(DcAddresses {
            ipv4: &["91.105.192.110"],
            ipv6: &[],
        }),
        _ => None,
    }
}

#[derive(Default)]
pub struct Stats {
    pub requests: AtomicU64,
    pub decoy_served: AtomicU64,
    pub bridge_ok: AtomicU64,
    pub bridge_rejects: AtomicU64,
    pub session_ok: AtomicU64,
    pub session_rejects: AtomicU64,
    pub ws_lanes: AtomicU64,
    pub ws_mux: AtomicU64,
    pub https_sessions: AtomicU64,
    pub sessions_active: AtomicU64,
    pub streams: AtomicU64,
    pub dc_ok: AtomicU64,
    pub dc_ok_ipv6: AtomicU64,
    pub dc_fails: AtomicU64,
    pub bytes_up: AtomicU64,
    pub bytes_down: AtomicU64,
    pub rate_limited: AtomicU64,
}

pub struct AppConfig {
    pub listen_addr: String,
    pub admin_key: String,
    pub public_host: String,
    pub decoy_url: String,
    pub default_carrier: String,
    pub session_path: String,
    pub ws_path: String,
    pub up_path: String,
    pub down_path: String,
    pub secret_bytes: [u8; 16],
    pub secret_hex: String,
    pub token_key: [u8; 32],
    pub profile_secrets: Vec<(&'static str, u8, [u8; 16], String)>,
    pub users_file: PathBuf,
    pub users: RwLock<Vec<UserEntry>>,
    pub stats: Stats,
    pub started_at: Instant,
    pub dc_cooldowns: DashMap<String, Instant>,
    pub http_client: reqwest::Client,
}

impl AppConfig {
    pub fn from_env() -> Arc<Self> {
        let listen_addr = std::env::var("LISTEN_ADDR").unwrap_or_else(|_| "0.0.0.0:8080".into());
        let admin_key = std::env::var("ADMIN_KEY").unwrap_or_default().trim().to_string();
        let public_host = std::env::var("PUBLIC_HOST").unwrap_or_default().trim().to_lowercase();
        let decoy_url = std::env::var("DECOY_URL").unwrap_or_default().trim().to_string();
        let default_carrier = std::env::var("CARRIER").unwrap_or_else(|_| "websocket-lanes".into());
        let session_path = std::env::var("SESSION_PATH").unwrap_or_else(|_| "/api/v1/session".into());
        let ws_path = std::env::var("WS_PATH").unwrap_or_else(|_| "/api/v1/ws".into());
        let up_path = std::env::var("UP_PATH").unwrap_or_else(|_| "/api/v1/up".into());
        let down_path = std::env::var("DOWN_PATH").unwrap_or_else(|_| "/api/v1/down".into());
        let data_dir = PathBuf::from(std::env::var("DATA_DIR").unwrap_or_else(|_| ".".into()));
        let users_file = data_dir.join("telegate_users.json");

        let secret_bytes = std::env::var("SECRET")
            .ok()
            .and_then(|s| parse_secret(&s))
            .unwrap_or_else(|| {
                let d = sha256(&[b"telegate-master-secret-v1\n", admin_key.as_bytes()]);
                let mut out = [0u8; 16];
                out.copy_from_slice(&d[..16]);
                out
            });
        let secret_hex = hex::encode(secret_bytes);

        let token_key = sha256(&[
            b"telegate-token-key-v1\n",
            secret_hex.as_bytes(),
            b"\n",
            admin_key.as_bytes(),
        ]);

        let mut profile_secrets = Vec::new();
        for p in OPERATOR_PROFILES {
            let d = sha256(&[
                b"telegate-profile-secret-v1\n",
                secret_hex.as_bytes(),
                b"\n",
                p.id.as_bytes(),
            ]);
            let mut b = [0u8; 16];
            b.copy_from_slice(&d[..16]);
            profile_secrets.push((p.id, p.mode, b, hex::encode(b)));
        }

        let initial_users: Vec<UserEntry> = std::fs::read_to_string(&users_file)
            .ok()
            .and_then(|s| serde_json::from_str(&s).ok())
            .unwrap_or_default();

        let http_client = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(6))
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .expect("http client");

        Arc::new(Self {
            listen_addr,
            admin_key,
            public_host,
            decoy_url,
            default_carrier,
            session_path,
            ws_path,
            up_path,
            down_path,
            secret_bytes,
            secret_hex,
            token_key,
            profile_secrets,
            users_file,
            users: RwLock::new(initial_users),
            stats: Stats::default(),
            started_at: Instant::now(),
            dc_cooldowns: DashMap::new(),
            http_client,
        })
    }

    pub fn save_users(&self) {
        if let Ok(guard) = self.users.read() {
            if let Ok(json) = serde_json::to_string_pretty(&*guard) {
                let _ = std::fs::write(&self.users_file, json);
            }
        }
    }

    pub fn resolve_secret(&self, mode: u8, user_slot: u16) -> Option<[u8; 16]> {
        if user_slot > 0 {
            let guard = self.users.read().ok()?;
            let u = guard.iter().find(|u| u.slot == user_slot && !u.revoked)?;
            return parse_secret(&u.secret_hex);
        }
        if let Some((_, _, b, _)) = self.profile_secrets.iter().find(|(_, m, _, _)| *m == mode) {
            return Some(*b);
        }
        Some(self.secret_bytes)
    }

    pub fn is_user_active(&self, user_slot: u16) -> bool {
        if user_slot == 0 {
            return true;
        }
        self.users
            .read()
            .map(|g| g.iter().any(|u| u.slot == user_slot && !u.revoked))
            .unwrap_or(false)
    }

    pub fn profile_for_mode(&self, mode: u8) -> Option<&'static OperatorProfile> {
        OPERATOR_PROFILES.iter().find(|p| p.mode == mode)
    }

    pub fn uptime_secs(&self) -> u64 {
        self.started_at.elapsed().as_secs()
    }

    pub fn inc_req(&self) {
        self.stats.requests.fetch_add(1, Ordering::Relaxed);
    }
}
