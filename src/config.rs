use crate::error::AppError;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

#[cfg(target_os = "macos")]
fn darwin_user_temp_dir() -> Option<PathBuf> {
    use std::ffi::{CStr, OsStr};
    use std::os::unix::ffi::OsStrExt;
    const CS_DARWIN_USER_TEMP_DIR: i32 = 65537;
    const PATH_MAX: usize = 1024;
    extern "C" {
        fn confstr(name: i32, buf: *mut std::ffi::c_char, len: usize) -> usize;
    }
    let mut buf = vec![0 as std::ffi::c_char; PATH_MAX];
    let n = unsafe { confstr(CS_DARWIN_USER_TEMP_DIR, buf.as_mut_ptr(), buf.len()) };
    if n == 0 || n > buf.len() {
        return None;
    }
    let s = unsafe { CStr::from_ptr(buf.as_ptr()) };
    Some(PathBuf::from(OsStr::from_bytes(s.to_bytes())))
}

#[cfg(unix)]
fn is_managed_namespace_dir(name: &str, uid: u32) -> bool {
    let prefix = format!("xmsg-{uid}-");
    let Some(digest) = name.strip_prefix(&prefix) else {
        return false;
    };
    digest.len() == 12
        && digest
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

#[cfg(unix)]
pub fn discover_managed_socket_dir(parent: &Path, uid: u32) -> Result<Option<PathBuf>, AppError> {
    use std::os::unix::fs::{FileTypeExt, MetadataExt, PermissionsExt};

    let Ok(entries) = fs::read_dir(parent) else {
        return Ok(None);
    };
    let mut matches: Vec<PathBuf> = entries
        .filter_map(|entry| entry.ok())
        .filter_map(|entry| {
            let name = entry.file_name();
            let name_str = name.to_str()?;
            if !is_managed_namespace_dir(name_str, uid) {
                return None;
            }
            let path = entry.path();
            let dir_meta = fs::symlink_metadata(&path).ok()?;
            if dir_meta.file_type().is_symlink()
                || !dir_meta.is_dir()
                || dir_meta.uid() != uid
                || (dir_meta.permissions().mode() & 0o777) != 0o700
            {
                return None;
            }
            let reg_meta = fs::symlink_metadata(path.join("register.sock")).ok()?;
            if !reg_meta.file_type().is_socket() || reg_meta.uid() != uid {
                return None;
            }
            Some(path)
        })
        .collect();
    matches.sort();
    match matches.len() {
        0 => Ok(None),
        1 => Ok(matches.into_iter().next()),
        _ => {
            let candidates = matches
                .iter()
                .map(|p| p.display().to_string())
                .collect::<Vec<_>>()
                .join(", ");
            Err(AppError::Config(format!(
                "Multiple managed xmsg socket directories found for uid {uid}: {candidates}; set `xmsg_socket` explicitly"
            )))
        }
    }
}

pub fn socket_dir_for_env(xdg_var: Option<&str>) -> Result<PathBuf, AppError> {
    let uid = xmsg::client::current_uid();
    if let Some(val) = xdg_var.filter(|s| !s.trim().is_empty()) {
        let base = PathBuf::from(val);
        #[cfg(unix)]
        if let Some(managed) = discover_managed_socket_dir(&base, uid)? {
            return Ok(managed);
        }
        return Ok(base.join("xmsg"));
    }
    #[cfg(target_os = "macos")]
    {
        if let Some(managed) = discover_managed_socket_dir(Path::new("/tmp"), uid)? {
            return Ok(managed);
        }
        if let Some(dir) = darwin_user_temp_dir() {
            return Ok(dir.join("xmsg"));
        }
    }
    Err(AppError::Config(
        "Neither `xmsg_socket` in config nor `XDG_RUNTIME_DIR` in environment is set; refusing to guess an xmsg socket directory".to_string(),
    ))
}

fn default_xmsg_socket() -> PathBuf {
    PathBuf::new()
}

fn default_service_name() -> String {
    "matrix-xmsg".to_string()
}

fn default_expert_ref() -> String {
    "claude".to_string()
}

fn default_history_n() -> usize {
    30
}

fn default_history_byte_cap() -> usize {
    12 * 1024
}

fn default_resync_byte_cap() -> usize {
    65536
}

fn default_resync_page_bytes() -> usize {
    8192
}

fn default_context_max_lines() -> usize {
    20
}

fn default_context_max_bytes() -> usize {
    8192
}

fn default_sender_window_secs() -> u64 {
    900
}

fn default_context_rate_limit_count() -> usize {
    6
}

fn default_context_rate_limit_window_secs() -> u64 {
    600
}

fn default_rate_limit_count() -> usize {
    10
}

fn default_rate_limit_window_secs() -> u64 {
    600
}

fn default_size_cap_bytes() -> usize {
    4096
}

fn default_answer_timeout_secs() -> u64 {
    600
}

fn default_session_live_secs() -> u64 {
    3600
}

fn default_guard_timeout_secs() -> u64 {
    150
}

fn default_guard_retry_budget() -> usize {
    3
}

fn default_screen_mentions() -> bool {
    true
}

fn default_screen_solicited() -> bool {
    true
}

fn default_guard_outage_dm_window_secs() -> u64 {
    3600
}

fn default_inbox_retry_budget() -> usize {
    10
}

fn default_db_path() -> PathBuf {
    PathBuf::from("/var/lib/matrix-xmsg/matrix-xmsg.db")
}

fn default_undecryptable_wait_secs() -> u64 {
    10
}

fn default_reply_controls() -> bool {
    true
}

fn default_forward_retry_window_secs() -> u64 {
    86_400
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum Admission {
    #[default]
    Trusted,
    Public,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "lowercase")]
pub enum GuardFailureMode {
    #[default]
    Closed,
    Open,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExpertRefs {
    pub public: String,
    pub trusted: String,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct RoomRoute {
    #[serde(default)]
    pub expert_ref: Option<String>,
    #[serde(default)]
    pub expert_refs: Option<ExpertRefs>,
    #[serde(default)]
    pub screen_mentions: Option<bool>,
    #[serde(default)]
    pub screen_solicited: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Route<'a> {
    expert_ref: &'a str,
    expert_refs: Option<&'a ExpertRefs>,
    pub screen_mentions: bool,
    pub screen_solicited: bool,
}

impl<'a> Route<'a> {
    pub fn ref_for_tier(&self, tier: &str) -> &'a str {
        if let Some(refs) = self.expert_refs {
            match tier {
                "trusted" => &refs.trusted,
                _ => &refs.public,
            }
        } else {
            self.expert_ref
        }
    }
}

pub fn route_for<'a>(config: &'a Config, room_id: &str) -> Route<'a> {
    config.route_for(room_id)
}

fn bare_room_name(room_id_or_alias: &str) -> Option<&str> {
    room_id_or_alias
        .strip_prefix('!')
        .or_else(|| room_id_or_alias.strip_prefix('#'))
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Config {
    pub homeserver_url: String,
    pub bot_mxid: String,
    pub access_token_file: PathBuf,
    #[serde(default)]
    pub store_passphrase_file: Option<PathBuf>,
    pub rooms: Vec<String>,
    pub trusted_mxids: Vec<String>,
    pub owner_mxid: String,

    #[serde(default)]
    pub admission: Admission,

    #[serde(default = "default_xmsg_socket")]
    pub xmsg_socket: PathBuf,

    #[serde(default = "default_service_name")]
    pub service_name: String,

    #[serde(default = "default_expert_ref")]
    pub expert_ref: String,

    #[serde(default)]
    pub expert_refs: Option<ExpertRefs>,

    #[serde(default)]
    pub room_routes: BTreeMap<String, RoomRoute>,

    #[serde(default)]
    pub open_thread_nodes: Vec<String>,

    #[serde(default)]
    pub guard_ref: String,

    #[serde(default = "default_guard_timeout_secs")]
    pub guard_timeout_secs: u64,

    #[serde(default = "default_guard_retry_budget")]
    pub guard_retry_budget: usize,

    #[serde(default = "default_screen_mentions")]
    pub screen_mentions: bool,

    #[serde(default = "default_screen_solicited")]
    pub screen_solicited: bool,

    #[serde(default)]
    pub guard_failure_mode: GuardFailureMode,
    #[serde(default)]
    pub guard_review_scope: bool,

    #[serde(default = "default_guard_outage_dm_window_secs")]
    pub guard_outage_dm_window_secs: u64,

    #[serde(default = "default_inbox_retry_budget")]
    pub inbox_retry_budget: usize,

    #[serde(default = "default_history_n")]
    pub history_n: usize,

    #[serde(default = "default_history_byte_cap")]
    pub history_byte_cap: usize,

    #[serde(default = "default_resync_byte_cap")]
    pub resync_byte_cap: usize,

    #[serde(default = "default_resync_page_bytes")]
    pub resync_page_bytes: usize,

    #[serde(default = "default_context_max_lines")]
    pub context_max_lines: usize,

    #[serde(default = "default_context_max_bytes")]
    pub context_max_bytes: usize,

    #[serde(default = "default_sender_window_secs")]
    pub sender_window_secs: u64,

    #[serde(default = "default_context_rate_limit_count")]
    pub context_rate_limit_count: usize,

    #[serde(default = "default_context_rate_limit_window_secs")]
    pub context_rate_limit_window_secs: u64,

    #[serde(default = "default_rate_limit_count")]
    pub rate_limit_count: usize,

    #[serde(default = "default_rate_limit_window_secs")]
    pub rate_limit_window_secs: u64,

    #[serde(default = "default_size_cap_bytes")]
    pub size_cap_bytes: usize,

    #[serde(default = "default_answer_timeout_secs")]
    pub answer_timeout_secs: u64,

    #[serde(default = "default_session_live_secs")]
    pub session_live_secs: u64,

    #[serde(default = "default_undecryptable_wait_secs")]
    pub undecryptable_wait_secs: u64,

    #[serde(default = "default_db_path")]
    pub db_path: PathBuf,

    #[serde(default = "default_reply_controls")]
    pub reply_controls: bool,

    #[serde(default = "default_forward_retry_window_secs")]
    pub forward_retry_window_secs: u64,
}

impl Config {
    pub fn validate(&self) -> Result<(), AppError> {
        ::xmsg::client::validate_service_name(&self.service_name).map_err(|_| {
            AppError::Config(format!("invalid service name `{}`", self.service_name))
        })?;

        if let Some(ref refs) = self.expert_refs {
            if refs.public.trim().is_empty() || refs.trusted.trim().is_empty() {
                return Err(AppError::Config(
                    "`expert_refs.public` and `expert_refs.trusted` must both be non-empty"
                        .to_string(),
                ));
            }
        }

        for (key, route) in &self.room_routes {
            // Refuse a key in `room_routes` that is in `rooms` (or `room_routes`) under another spelling (alias vs id)
            if let Some(bare_key) = bare_room_name(key) {
                if let Some(other) = self
                    .rooms
                    .iter()
                    .find(|r| *r != key && bare_room_name(r) == Some(bare_key))
                {
                    return Err(AppError::Config(format!(
                        "`room_routes` key `{key}` is in `rooms` under another spelling (`{other}`; alias vs room id)"
                    )));
                }
                if let Some(other) = self
                    .room_routes
                    .keys()
                    .find(|k| *k != key && bare_room_name(k) == Some(bare_key))
                {
                    return Err(AppError::Config(format!(
                        "`room_routes` has ambiguous alias/id keys `{key}` and `{other}`"
                    )));
                }
            }
            if (key.starts_with('#') && self.rooms.iter().any(|r| r.starts_with('!')))
                || (key.starts_with('!') && self.rooms.iter().any(|r| r.starts_with('#')))
            {
                return Err(AppError::Config(format!(
                    "`room_routes` key `{key}` mixes alias (`#`) and room id (`!`) spellings with `rooms`"
                )));
            }

            // Refuse a key in `room_routes` that is not in `rooms`
            if !self.rooms.iter().any(|r| r == key) {
                return Err(AppError::Config(format!(
                    "`room_routes` key `{key}` is not in `rooms`"
                )));
            }

            if let Some(ref r) = route.expert_ref {
                if r.trim().is_empty() {
                    return Err(AppError::Config(format!(
                        "`room_routes[\"{key}\"].expert_ref` must not be empty"
                    )));
                }
            }
            if let Some(ref refs) = route.expert_refs {
                if refs.public.trim().is_empty() || refs.trusted.trim().is_empty() {
                    return Err(AppError::Config(format!(
                        "`room_routes[\"{key}\"].expert_refs.public` and `.trusted` must both be non-empty"
                    )));
                }
            }
        }

        let mentions_on = self.screen_mentions
            || self
                .room_routes
                .values()
                .any(|r| r.screen_mentions == Some(true));
        let solicited_on = self.screen_solicited
            || self
                .room_routes
                .values()
                .any(|r| r.screen_solicited == Some(true));
        if (mentions_on || solicited_on) && self.guard_ref.trim().is_empty() {
            let mut active = Vec::new();
            if mentions_on {
                active.push("`screen_mentions`");
            }
            if solicited_on {
                active.push("`screen_solicited`");
            }
            return Err(AppError::Config(format!(
                "`guard_ref` must be set when {} is enabled (set `guard_ref` or set both `screen_mentions = false` and `screen_solicited = false`)",
                active.join(" or ")
            )));
        }

        Ok(())
    }

    pub fn from_toml_str_with_env(content: &str, xdg_var: Option<&str>) -> Result<Self, AppError> {
        let (cfg, _) = Self::from_toml_str_with_env_explicit(content, xdg_var)?;
        Ok(cfg)
    }

    pub fn from_toml_str_with_env_explicit(
        content: &str,
        xdg_var: Option<&str>,
    ) -> Result<(Self, bool), AppError> {
        let mut cfg: Self = toml::from_str(content)
            .map_err(|e| AppError::Config(format!("Failed to parse TOML config: {e}")))?;
        let explicit = !cfg.xmsg_socket.as_os_str().is_empty();
        if !explicit {
            cfg.xmsg_socket = socket_dir_for_env(xdg_var)?;
        }
        cfg.validate()?;
        Ok((cfg, explicit))
    }

    pub fn from_toml_str(content: &str) -> Result<Self, AppError> {
        let xdg = std::env::var("XDG_RUNTIME_DIR").ok();
        Self::from_toml_str_with_env(content, xdg.as_deref())
    }

    pub fn from_file(path: &Path) -> Result<Self, AppError> {
        let (cfg, _) = Self::from_file_with_explicit(path)?;
        Ok(cfg)
    }

    pub fn from_file_with_explicit(path: &Path) -> Result<(Self, bool), AppError> {
        let content = fs::read_to_string(path).map_err(|e| {
            AppError::Config(format!(
                "Failed to read config file at {}: {e}",
                path.display()
            ))
        })?;
        let xdg = std::env::var("XDG_RUNTIME_DIR").ok();
        Self::from_toml_str_with_env_explicit(&content, xdg.as_deref())
    }

    pub fn route_for(&self, room_id: &str) -> Route<'_> {
        if let Some(rr) = self.room_routes.get(room_id) {
            let (expert_ref, expert_refs) = if let Some(ref refs) = rr.expert_refs {
                (self.expert_ref.as_str(), Some(refs))
            } else if let Some(ref r) = rr.expert_ref {
                (r.as_str(), None)
            } else {
                (self.expert_ref.as_str(), self.expert_refs.as_ref())
            };
            Route {
                expert_ref,
                expert_refs,
                screen_mentions: rr.screen_mentions.unwrap_or(self.screen_mentions),
                screen_solicited: rr.screen_solicited.unwrap_or(self.screen_solicited),
            }
        } else {
            Route {
                expert_ref: &self.expert_ref,
                expert_refs: self.expert_refs.as_ref(),
                screen_mentions: self.screen_mentions,
                screen_solicited: self.screen_solicited,
            }
        }
    }

    pub fn has_strict_service_routes(&self) -> bool {
        self.rooms.iter().any(|room| {
            let route = self.route_for(room);
            ["public", "trusted"]
                .into_iter()
                .any(|tier| route.ref_for_tier(tier).trim().starts_with("svc:"))
                || ((route.screen_mentions || route.screen_solicited)
                    && !self.guard_ref.trim().is_empty())
        })
    }

    pub fn load_secret_file(path: &Path, label: &str) -> Result<String, AppError> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            let meta = fs::metadata(path).map_err(|e| {
                AppError::Config(format!(
                    "Failed to read {label} from {}: {e}",
                    path.display()
                ))
            })?;
            let mode = meta.permissions().mode() & 0o777;
            // systemd LoadCredential mounts /run/credentials/<unit> (0550) and writes
            // the credential file inside it with mode 0440.
            let is_systemd_cred = mode == 0o440 && path.starts_with("/run/credentials/");
            if mode & 0o077 != 0 && !is_systemd_cred {
                return Err(AppError::Config(format!(
                    "{label} file {} has mode {:04o}; refusing to start because it is group- or world-readable (expected 0600 or 0400)",
                    path.display(),
                    mode
                )));
            }
        }
        let secret = fs::read_to_string(path).map_err(|e| {
            AppError::Config(format!(
                "Failed to read {label} from {}: {e}",
                path.display()
            ))
        })?;
        let trimmed = secret.trim();
        if trimmed.is_empty() {
            return Err(AppError::Config(format!(
                "{label} file {} is empty",
                path.display()
            )));
        }
        Ok(trimmed.to_string())
    }

    pub fn load_access_token(&self) -> Result<String, AppError> {
        Self::load_secret_file(&self.access_token_file, "Access token")
    }

    pub fn load_store_passphrase(&self) -> Result<String, AppError> {
        let path = self.store_passphrase_file.as_ref().ok_or_else(|| {
            AppError::Config(
                "`store_passphrase_file` is required in config for E2EE crypto store".to_string(),
            )
        })?;
        Self::load_secret_file(path, "Store passphrase")
    }

    pub fn load_recovery_key(path: &Path) -> Result<String, AppError> {
        Self::load_secret_file(path, "Recovery key")
    }

    pub fn crypto_store_dir(&self) -> PathBuf {
        self.db_path
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("/var/lib/matrix-xmsg"))
            .to_path_buf()
    }

    pub fn is_room_allowlisted(&self, room_id_or_alias: &str) -> bool {
        self.rooms.iter().any(|r| r == room_id_or_alias)
    }

    pub fn is_user_trusted(&self, user_mxid: &str) -> bool {
        self.owner_mxid == user_mxid || self.trusted_mxids.iter().any(|u| u == user_mxid)
    }

    pub fn xmsg_register_socket(&self) -> PathBuf {
        self.xmsg_socket.join("register.sock")
    }

    pub fn xmsg_agent_socket(&self) -> PathBuf {
        self.xmsg_socket.join("agent.sock")
    }

    pub fn resolve_runtime_xmsg_socket(&self) -> Result<Option<(PathBuf, PathBuf)>, AppError> {
        #[cfg(unix)]
        {
            let uid = xmsg::client::current_uid();
            if let Some(parent) = self.xmsg_socket.parent() {
                if let Some(dir) = discover_managed_socket_dir(parent, uid)? {
                    return Ok(Some((dir.join("register.sock"), dir.join("agent.sock"))));
                }
            }
            if let Some(dir) = discover_managed_socket_dir(Path::new("/tmp"), uid)? {
                return Ok(Some((dir.join("register.sock"), dir.join("agent.sock"))));
            }
        }
        Ok(None)
    }

    pub fn xmsg_http_socket(&self) -> PathBuf {
        self.xmsg_socket.join("http.sock")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_guard_defaults() {
        let toml_str = r#"
            homeserver_url = "https://matrix.example.org"
            bot_mxid = "@genie:example.org"
            access_token_file = "/tmp/token"
            rooms = ["!room:example.org"]
            trusted_mxids = []
            owner_mxid = "@owner:example.org"
            guard_ref = "genie-guard"
        "#;
        let cfg = Config::from_toml_str_with_env(toml_str, Some("/run/user/1001")).unwrap();
        assert_eq!(cfg.guard_ref, "genie-guard");
        assert!(!cfg.guard_review_scope);
        assert_eq!(cfg.guard_timeout_secs, 150);
        assert_eq!(cfg.guard_retry_budget, 3);
        assert!(cfg.screen_mentions);
        assert!(cfg.screen_solicited);
        assert_eq!(cfg.guard_failure_mode, GuardFailureMode::Closed);
        assert_eq!(cfg.guard_outage_dm_window_secs, 3600);
        assert_eq!(
            cfg.xmsg_http_socket(),
            PathBuf::from("/run/user/1001/xmsg/http.sock")
        );
    }

    #[test]
    fn test_guard_m26_explicit_options() {
        let toml_str = r#"
            homeserver_url = "https://matrix.example.org"
            bot_mxid = "@genie:example.org"
            access_token_file = "/tmp/token"
            rooms = ["!room:example.org"]
            trusted_mxids = []
            owner_mxid = "@owner:example.org"
            screen_mentions = false
            screen_solicited = false
            guard_review_scope = true
            guard_failure_mode = "open"
            guard_outage_dm_window_secs = 600
        "#;
        let cfg = Config::from_toml_str_with_env(toml_str, Some("/run/user/1001")).unwrap();
        assert!(!cfg.screen_mentions);
        assert!(!cfg.screen_solicited);
        assert!(cfg.guard_ref.is_empty());
        assert_eq!(cfg.guard_failure_mode, GuardFailureMode::Open);
        assert!(cfg.guard_review_scope);
        assert_eq!(cfg.guard_outage_dm_window_secs, 600);
    }

    #[test]
    fn test_admission_default_trusted() {
        let toml_str = r#"
            homeserver_url = "https://matrix.example.org"
            bot_mxid = "@genie:example.org"
            access_token_file = "/tmp/token"
            rooms = ["!room:example.org"]
            trusted_mxids = ["@alice:example.org"]
            owner_mxid = "@owner:example.org"
        "#;
        let cfg: Config = toml::from_str(toml_str).unwrap();
        assert_eq!(cfg.admission, Admission::Trusted);
    }

    #[test]
    fn test_admission_public() {
        let toml_str = r#"
            homeserver_url = "https://matrix.example.org"
            bot_mxid = "@genie:example.org"
            access_token_file = "/tmp/token"
            rooms = ["!room:example.org"]
            trusted_mxids = []
            owner_mxid = "@owner:example.org"
            admission = "public"
        "#;
        let cfg: Config = toml::from_str(toml_str).unwrap();
        assert_eq!(cfg.admission, Admission::Public);
    }

    #[test]
    fn test_admission_explicit_trusted() {
        let toml_str = r#"
            homeserver_url = "https://matrix.example.org"
            bot_mxid = "@genie:example.org"
            access_token_file = "/tmp/token"
            rooms = ["!room:example.org"]
            trusted_mxids = []
            owner_mxid = "@owner:example.org"
            admission = "trusted"
        "#;
        let cfg: Config = toml::from_str(toml_str).unwrap();
        assert_eq!(cfg.admission, Admission::Trusted);
    }

    #[test]
    fn test_xmsg_endpoint_tcp_default() {
        let toml_str = r#"
            homeserver_url = "https://matrix.example.org"
            bot_mxid = "@genie:example.org"
            access_token_file = "/tmp/token"
            rooms = ["!room:example.org"]
            trusted_mxids = []
            owner_mxid = "@owner:example.org"
            guard_ref = "genie-guard"
        "#;
        let cfg = Config::from_toml_str_with_env(toml_str, Some("/run/user/1001")).unwrap();
        let expected_dir = PathBuf::from("/run/user/1001/xmsg");
        assert_eq!(cfg.xmsg_socket, expected_dir);
        assert_eq!(
            cfg.xmsg_register_socket(),
            expected_dir.join("register.sock")
        );
        assert_eq!(cfg.xmsg_agent_socket(), expected_dir.join("agent.sock"));
    }

    #[test]
    fn test_socket_dir_for_env() {
        assert_eq!(
            socket_dir_for_env(Some("/run/user/1001")).unwrap(),
            PathBuf::from("/run/user/1001/xmsg")
        );
        #[cfg(not(target_os = "macos"))]
        {
            let err = socket_dir_for_env(None).unwrap_err().to_string();
            assert!(err.contains("xmsg_socket"), "{err}");
            assert!(err.contains("XDG_RUNTIME_DIR"), "{err}");
        }
    }

    #[cfg(unix)]
    #[test]
    fn test_discover_managed_socket_dir_zero_one_and_multiple() {
        use std::os::unix::fs::PermissionsExt;
        use std::os::unix::net::UnixListener;

        let parent = tempfile::tempdir().unwrap();
        let uid = xmsg::client::current_uid();

        // Zero matches
        assert_eq!(
            discover_managed_socket_dir(parent.path(), uid).unwrap(),
            None
        );

        // One match
        let dir1 = parent.path().join(format!("xmsg-{uid}-111111111111"));
        fs::create_dir(&dir1).unwrap();
        fs::set_permissions(&dir1, fs::Permissions::from_mode(0o700)).unwrap();
        let _sock1 = UnixListener::bind(dir1.join("register.sock")).unwrap();
        assert_eq!(
            discover_managed_socket_dir(parent.path(), uid).unwrap(),
            Some(dir1.clone())
        );

        let toml_str = r#"
            homeserver_url = "https://matrix.example.org"
            bot_mxid = "@genie:example.org"
            access_token_file = "/tmp/token"
            rooms = ["!room:example.org"]
            trusted_mxids = []
            owner_mxid = "@owner:example.org"
            guard_ref = "genie-guard"
        "#;
        let cfg = Config::from_toml_str_with_env(toml_str, Some(parent.path().to_str().unwrap()))
            .unwrap();
        assert_eq!(cfg.xmsg_socket, dir1);

        // Two matches -> refusal naming all candidates and telling user to set xmsg_socket
        let dir2 = parent.path().join(format!("xmsg-{uid}-222222222222"));
        fs::create_dir(&dir2).unwrap();
        fs::set_permissions(&dir2, fs::Permissions::from_mode(0o700)).unwrap();
        let _sock2 = UnixListener::bind(dir2.join("register.sock")).unwrap();

        let err = discover_managed_socket_dir(parent.path(), uid)
            .unwrap_err()
            .to_string();
        assert!(err.contains(&dir1.display().to_string()), "{err}");
        assert!(err.contains(&dir2.display().to_string()), "{err}");
        assert!(err.contains("xmsg_socket"), "{err}");

        let cfg_err =
            Config::from_toml_str_with_env(toml_str, Some(parent.path().to_str().unwrap()))
                .unwrap_err()
                .to_string();
        assert!(cfg_err.contains(&dir1.display().to_string()), "{cfg_err}");
        assert!(cfg_err.contains(&dir2.display().to_string()), "{cfg_err}");
        assert!(cfg_err.contains("xmsg_socket"), "{cfg_err}");
    }

    #[test]
    fn test_xmsg_socket_custom() {
        let toml_str = r#"
            homeserver_url = "https://matrix.example.org"
            bot_mxid = "@genie:example.org"
            access_token_file = "/tmp/token"
            rooms = ["!room:example.org"]
            trusted_mxids = []
            owner_mxid = "@owner:example.org"
            xmsg_socket = "/tmp/test-xmsg"
        "#;
        let cfg: Config = toml::from_str(toml_str).unwrap();
        assert_eq!(cfg.xmsg_socket, PathBuf::from("/tmp/test-xmsg"));
        assert_eq!(
            cfg.xmsg_register_socket(),
            PathBuf::from("/tmp/test-xmsg/register.sock")
        );
        assert_eq!(
            cfg.xmsg_agent_socket(),
            PathBuf::from("/tmp/test-xmsg/agent.sock")
        );
    }

    #[test]
    fn test_answer_timeout_secs_default_m29() {
        let toml_str = r#"
            homeserver_url = "https://matrix.example.org"
            bot_mxid = "@genie:example.org"
            access_token_file = "/tmp/token"
            rooms = ["!room:example.org"]
            trusted_mxids = []
            owner_mxid = "@owner:example.org"
        "#;
        let cfg: Config = toml::from_str(toml_str).unwrap();
        assert_eq!(cfg.answer_timeout_secs, 600);
    }

    #[test]
    fn test_session_live_secs_default() {
        let toml_str = r#"
            homeserver_url = "https://matrix.example.org"
            bot_mxid = "@genie:example.org"
            access_token_file = "/tmp/token"
            rooms = ["!room:example.org"]
            trusted_mxids = []
            owner_mxid = "@owner:example.org"
        "#;
        let cfg: Config = toml::from_str(toml_str).unwrap();
        assert_eq!(cfg.session_live_secs, 3600);
    }

    #[test]
    fn test_resync_byte_cap_default() {
        let toml_str = r#"
            homeserver_url = "https://matrix.example.org"
            bot_mxid = "@genie:example.org"
            access_token_file = "/tmp/token"
            rooms = ["!room:example.org"]
            trusted_mxids = []
            owner_mxid = "@owner:example.org"
        "#;
        let cfg: Config = toml::from_str(toml_str).unwrap();
        assert_eq!(cfg.resync_byte_cap, 65536);
    }

    #[test]
    fn test_inbox_retry_budget_default() {
        let toml_str = r#"
            homeserver_url = "https://matrix.example.org"
            bot_mxid = "@genie:example.org"
            access_token_file = "/tmp/token"
            rooms = ["!room:example.org"]
            trusted_mxids = []
            owner_mxid = "@owner:example.org"
        "#;
        let cfg: Config = toml::from_str(toml_str).unwrap();
        assert_eq!(cfg.inbox_retry_budget, 10);
    }

    #[cfg(unix)]
    #[test]
    fn test_load_access_token_enforces_mode_0600_or_0400() {
        use std::os::unix::fs::PermissionsExt;
        let dir = tempfile::tempdir().unwrap();
        let token_path = dir.path().join("matrix-token");
        fs::write(&token_path, "syt_secret_token_123\n").unwrap();

        let toml_str = format!(
            r#"
            homeserver_url = "https://matrix.example.org"
            bot_mxid = "@genie:example.org"
            access_token_file = "{}"
            rooms = ["!room:example.org"]
            trusted_mxids = []
            owner_mxid = "@owner:example.org"
        "#,
            token_path.display()
        );
        let cfg: Config = toml::from_str(&toml_str).unwrap();

        // 0644 (group- and world-readable) is refused naming the file and its mode
        fs::set_permissions(&token_path, fs::Permissions::from_mode(0o644)).unwrap();
        let err_644 = cfg.load_access_token().unwrap_err().to_string();
        assert!(
            err_644.contains(&token_path.display().to_string()),
            "{err_644}"
        );
        assert!(err_644.contains("0644"), "{err_644}");

        // 0640 (group-readable) is refused naming the file and its mode
        fs::set_permissions(&token_path, fs::Permissions::from_mode(0o640)).unwrap();
        let err_640 = cfg.load_access_token().unwrap_err().to_string();
        assert!(
            err_640.contains(&token_path.display().to_string()),
            "{err_640}"
        );
        assert!(err_640.contains("0640"), "{err_640}");

        // 0604 (world-readable) is refused naming the file and its mode
        fs::set_permissions(&token_path, fs::Permissions::from_mode(0o604)).unwrap();
        let err_604 = cfg.load_access_token().unwrap_err().to_string();
        assert!(
            err_604.contains(&token_path.display().to_string()),
            "{err_604}"
        );
        assert!(err_604.contains("0604"), "{err_604}");

        // 0600 succeeds
        fs::set_permissions(&token_path, fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(cfg.load_access_token().unwrap(), "syt_secret_token_123");

        // 0400 succeeds
        fs::set_permissions(&token_path, fs::Permissions::from_mode(0o400)).unwrap();
        assert_eq!(cfg.load_access_token().unwrap(), "syt_secret_token_123");
    }

    #[test]
    fn test_reply_controls_default_and_override() {
        let base = r#"
homeserver_url = "https://matrix.example.org"
bot_mxid = "@genie:example.org"
access_token_file = "/tmp/tok"
rooms = ["!r:example.org"]
trusted_mxids = []
owner_mxid = "@owner:example.org"
guard_ref = "genie-guard"
"#;
        let default_cfg: Config = toml::from_str(base).unwrap();
        assert!(default_cfg.reply_controls);
        assert_eq!(default_cfg.forward_retry_window_secs, 86_400);

        let disabled_cfg: Config = toml::from_str(&format!(
            "{base}reply_controls = false\nforward_retry_window_secs = 3600\n"
        ))
        .unwrap();
        assert!(!disabled_cfg.reply_controls);
        assert_eq!(disabled_cfg.forward_retry_window_secs, 3600);
    }
}
