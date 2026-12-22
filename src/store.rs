use crate::error::AppError;
use rusqlite::{params, Connection};
use std::path::Path;
use std::sync::Mutex;

pub struct Store {
    conn: Mutex<Connection>,
    /// Orders a forward's record before any reply to it is looked up. A forward holds it shared
    /// from its send until its record is in; the inbox takes it exclusively before it looks a
    /// reply's forward up. So a reply to a forward whose send returned, and whose record then
    /// went in, is held until that record is in, never dropped as unknown because it arrived
    /// before its send returned.
    ///
    /// A reply is still dropped as unknown when xmsg accepted a send that the bot never
    /// recorded:
    /// - the send times out (`FORWARD_SEND_TIMEOUT`) after xmsg accepted it, and its retry
    ///   under the same idempotency key fails or times out too;
    /// - the rebootstrap send fails, or times out on both attempts, after the delta was
    ///   accepted, so neither id is recorded;
    /// - a store write inside the gated region fails;
    /// - the send is a control message (deeper, trust, reaction controls), which is never
    ///   recorded as a forward.
    pub(crate) forward_gate: tokio::sync::RwLock<()>,
}

impl Store {
    pub fn new(path: &Path) -> Result<Self, AppError> {
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            use std::os::unix::fs::OpenOptionsExt;
            use std::os::unix::fs::PermissionsExt;

            if let Some(parent) = path
                .parent()
                .filter(|p| !p.as_os_str().is_empty() && !p.exists())
            {
                std::fs::DirBuilder::new()
                    .recursive(true)
                    .mode(0o700)
                    .create(parent)
                    .map_err(|e| {
                        AppError::Store(format!(
                            "Failed to create database parent directory {}: {e}",
                            parent.display()
                        ))
                    })?;
            }

            // Atomically create file with 0600 permissions if it does not exist
            let _ = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .mode(0o600)
                .open(path)
                .map_err(|e| {
                    AppError::Store(format!(
                        "Failed to create SQLite file with mode 0600 at {}: {e}",
                        path.display()
                    ))
                })?;

            // Ensure permissions are 0600 even if file pre-existed, and propagate failure
            std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600)).map_err(
                |e| {
                    AppError::Store(format!(
                        "Failed to set 0600 permissions on SQLite database at {}: {e}",
                        path.display()
                    ))
                },
            )?;
        }

        let conn = Connection::open(path).map_err(|e| {
            AppError::Store(format!(
                "Failed to open SQLite database at {}: {e}",
                path.display()
            ))
        })?;
        let store = Self {
            conn: Mutex::new(conn),
            forward_gate: Default::default(),
        };
        store.init_schema()?;
        Ok(store)
    }

    pub fn new_in_memory() -> Result<Self, AppError> {
        let conn = Connection::open_in_memory().map_err(|e| {
            AppError::Store(format!("Failed to open in-memory SQLite database: {e}"))
        })?;
        let store = Self {
            conn: Mutex::new(conn),
            forward_gate: Default::default(),
        };
        store.init_schema()?;
        Ok(store)
    }

    fn init_schema(&self) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS threads (
                thread_root_id TEXT PRIMARY KEY,
                message_ids_json TEXT NOT NULL,
                updated_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS rate_limits (
                user_mxid TEXT NOT NULL,
                timestamp INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_rate_limits_user ON rate_limits(user_mxid, timestamp);
            CREATE TABLE IF NOT EXISTS bot_meta (
                key TEXT PRIMARY KEY,
                value TEXT NOT NULL
            );
            DELETE FROM bot_meta WHERE key = 'sync_token';
            CREATE TABLE IF NOT EXISTS dm_rooms (
                user_mxid TEXT PRIMARY KEY,
                room_id TEXT NOT NULL,
                created_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS thread_askers (
                thread_root_id TEXT PRIMARY KEY,
                asker_mxid TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS bot_messages (
                event_id TEXT PRIMARY KEY,
                thread_root_id TEXT NOT NULL,
                timestamp INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_bot_messages_thread ON bot_messages(thread_root_id);
            CREATE TABLE IF NOT EXISTS control_events (
                message_id TEXT NOT NULL,
                user_mxid TEXT NOT NULL,
                control TEXT NOT NULL,
                timestamp INTEGER NOT NULL,
                PRIMARY KEY (message_id, user_mxid, control)
            );
            CREATE TABLE IF NOT EXISTS relayed_events (
                event_id TEXT PRIMARY KEY,
                timestamp INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS thread_cursors (
                thread_root_id TEXT PRIMARY KEY,
                cursor_event_id TEXT NOT NULL,
                forwarded_at INTEGER NOT NULL,
                session_id TEXT,
                target_ref TEXT
            );
            CREATE TABLE IF NOT EXISTS promoted_threads (
                thread_root_id TEXT PRIMARY KEY,
                promoted_by TEXT NOT NULL,
                promoted_at INTEGER NOT NULL
            );CREATE TABLE IF NOT EXISTS forwarded_messages (
                message_id TEXT PRIMARY KEY,
                room_id TEXT NOT NULL,
                thread_root_id TEXT NOT NULL,
                event_id TEXT NOT NULL,
                sender_mxid TEXT NOT NULL,
                addressed INTEGER NOT NULL,
                sent_at INTEGER NOT NULL,
                ack_reaction_id TEXT,
                timeout_dm_sent INTEGER NOT NULL DEFAULT 0,
                reply_count INTEGER NOT NULL DEFAULT 0,
                session_id TEXT
            );
            CREATE INDEX IF NOT EXISTS idx_forwarded_messages_timeout ON forwarded_messages(addressed, reply_count, timeout_dm_sent, sent_at);
            CREATE TABLE IF NOT EXISTS thread_resyncs (
                thread_root_id TEXT PRIMARY KEY,
                last_resync_at INTEGER NOT NULL,
                last_offset INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS context_rate_limits (
                thread_root_id TEXT NOT NULL,
                timestamp INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_context_rate_limits_thread ON context_rate_limits(thread_root_id, timestamp);
            CREATE TABLE IF NOT EXISTS event_reply_targets (
                room_id TEXT NOT NULL,
                event_id TEXT NOT NULL,
                reply_to_event_id TEXT NOT NULL,
                PRIMARY KEY (room_id, event_id)
            );
            CREATE TABLE IF NOT EXISTS solicited_threads (
                root_event_id TEXT PRIMARY KEY,
                room_id TEXT NOT NULL,
                request_message_id TEXT NOT NULL,
                opened_at INTEGER NOT NULL,
                push_failed_dm_sent INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS guard_retries (
                event_id TEXT PRIMARY KEY,
                room_id TEXT NOT NULL,
                thread_root_id TEXT NOT NULL,
                attempts INTEGER NOT NULL,
                last_attempt_at INTEGER NOT NULL,
                failed_dm_sent INTEGER NOT NULL DEFAULT 0
            );
            CREATE TABLE IF NOT EXISTS inbox_retries (
                message_id TEXT PRIMARY KEY,
                attempts INTEGER NOT NULL,
                last_attempt_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS approval_requests (
                event_id TEXT PRIMARY KEY,
                thread_root_id TEXT NOT NULL,
                created_at INTEGER NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_approval_requests_thread ON approval_requests(thread_root_id);
            CREATE TABLE IF NOT EXISTS bot_reply_events (
                reply_message_id TEXT PRIMARY KEY,
                room_id TEXT NOT NULL,
                event_id TEXT NOT NULL,
                thread_root_id TEXT NOT NULL,
                author_principal TEXT NOT NULL,
                answered_mxid TEXT NOT NULL DEFAULT '',
                created_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS thread_escalations (
                thread_root_id TEXT PRIMARY KEY,
                asker_mxid TEXT NOT NULL,
                escalated_by TEXT NOT NULL,
                escalated_at INTEGER NOT NULL
            );
            CREATE TABLE IF NOT EXISTS forward_retries (
                event_id TEXT PRIMARY KEY,
                room_id TEXT NOT NULL,
                thread_root_id TEXT NOT NULL,
                sender_mxid TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                first_attempt_at INTEGER NOT NULL,
                last_attempt_at INTEGER NOT NULL,
                attempts INTEGER NOT NULL DEFAULT 1,
                notice_sent INTEGER NOT NULL DEFAULT 0,
                no_listener_reaction_id TEXT
            );",
        )
        .map_err(|e| AppError::Store(format!("Failed to initialize SQLite schema: {e}")))?;

        // Migrations for pre-existing databases
        let _ = conn.execute("ALTER TABLE thread_cursors ADD COLUMN session_id TEXT;", []);
        let _ = conn.execute("ALTER TABLE thread_cursors ADD COLUMN target_ref TEXT;", []);
        let _ = conn.execute(
            "ALTER TABLE forward_retries ADD COLUMN no_listener_reaction_id TEXT;",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE forwarded_messages ADD COLUMN session_id TEXT;",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE bot_reply_events ADD COLUMN answered_mxid TEXT NOT NULL DEFAULT '';",
            [],
        );
        let _ = conn.execute(
            "ALTER TABLE thread_resyncs ADD COLUMN last_offset INTEGER NOT NULL DEFAULT 0;",
            [],
        );

        Ok(())
    }

    /// Records an xmsg message_id associated with a Matrix thread root event ID.
    pub fn record_thread_message(
        &self,
        thread_root_id: &str,
        message_id: &str,
        now: i64,
    ) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        let mut existing_ids = Vec::<String>::new();

        let mut stmt = conn
            .prepare("SELECT message_ids_json FROM threads WHERE thread_root_id = ?1")
            .map_err(|e| AppError::Store(e.to_string()))?;

        let res = stmt.query_row(params![thread_root_id], |row| {
            let json_str: String = row.get(0)?;
            Ok(json_str)
        });

        if let Ok(json_str) = res {
            if let Ok(ids) = serde_json::from_str::<Vec<String>>(&json_str) {
                existing_ids = ids;
            }
        }

        if !existing_ids.contains(&message_id.to_string()) {
            existing_ids.push(message_id.to_string());
        }

        let new_json = serde_json::to_string(&existing_ids)
            .map_err(|e| AppError::Store(format!("Serialization error: {e}")))?;

        conn.execute(
            "INSERT INTO threads (thread_root_id, message_ids_json, updated_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(thread_root_id) DO UPDATE SET message_ids_json = ?2, updated_at = ?3",
            params![thread_root_id, new_json, now],
        )
        .map_err(|e| AppError::Store(e.to_string()))?;

        Ok(())
    }

    /// Retrieves all xmsg message_ids associated with a thread root event ID.
    pub fn get_thread_messages(&self, thread_root_id: &str) -> Result<Vec<String>, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT message_ids_json FROM threads WHERE thread_root_id = ?1")
            .map_err(|e| AppError::Store(e.to_string()))?;

        let res = stmt.query_row(params![thread_root_id], |row| {
            let json_str: String = row.get(0)?;
            Ok(json_str)
        });

        match res {
            Ok(json_str) => serde_json::from_str(&json_str)
                .map_err(|e| AppError::Store(format!("Failed to parse message IDs: {e}"))),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(Vec::new()),
            Err(e) => Err(AppError::Store(e.to_string())),
        }
    }

    /// Checks the user's rate limit against a sliding window and records the current timestamp if permitted.
    pub fn check_and_record_rate_limit(
        &self,
        user_mxid: &str,
        max_count: usize,
        window_secs: u64,
        now: i64,
    ) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        let cutoff = now - (window_secs as i64);

        // Purge expired records for this user
        let _ = conn.execute(
            "DELETE FROM rate_limits WHERE user_mxid = ?1 AND timestamp < ?2",
            params![user_mxid, cutoff],
        );

        let count: usize = conn
            .query_row(
                "SELECT COUNT(*) FROM rate_limits WHERE user_mxid = ?1 AND timestamp >= ?2",
                params![user_mxid, cutoff],
                |row| row.get(0),
            )
            .map_err(|e| AppError::Store(e.to_string()))?;

        if count >= max_count {
            return Err(AppError::RateLimitExceeded(user_mxid.to_string()));
        }

        conn.execute(
            "INSERT INTO rate_limits (user_mxid, timestamp) VALUES (?1, ?2)",
            params![user_mxid, now],
        )
        .map_err(|e| AppError::Store(e.to_string()))?;

        Ok(())
    }

    /// Looks up a cached DM room ID for an escalated user/owner.
    pub fn get_dm_room(&self, user_mxid: &str) -> Result<Option<String>, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT room_id FROM dm_rooms WHERE user_mxid = ?1")
            .map_err(|e| AppError::Store(e.to_string()))?;

        let res = stmt.query_row(params![user_mxid], |row| row.get(0));
        match res {
            Ok(room_id) => Ok(Some(room_id)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(AppError::Store(e.to_string())),
        }
    }

    /// Records a cached DM room ID for an escalated user/owner.
    pub fn set_dm_room(&self, user_mxid: &str, room_id: &str, now: i64) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO dm_rooms (user_mxid, room_id, created_at) VALUES (?1, ?2, ?3)
             ON CONFLICT(user_mxid) DO UPDATE SET room_id = ?2, created_at = ?3",
            params![user_mxid, room_id, now],
        )
        .map_err(|e| AppError::Store(e.to_string()))?;
        Ok(())
    }

    /// Records the original asking user of a thread root event ID.
    /// Preserves the original asker (INSERT OR IGNORE).
    pub fn record_thread_asker(
        &self,
        thread_root_id: &str,
        asker_mxid: &str,
    ) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR IGNORE INTO thread_askers (thread_root_id, asker_mxid) VALUES (?1, ?2)",
            params![thread_root_id, asker_mxid],
        )
        .map_err(|e| AppError::Store(format!("Failed to record thread asker: {e}")))?;
        Ok(())
    }

    /// Retrieves the original asking user of a thread root event ID.
    pub fn get_thread_asker(&self, thread_root_id: &str) -> Result<Option<String>, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT asker_mxid FROM thread_askers WHERE thread_root_id = ?1")
            .map_err(|e| AppError::Store(e.to_string()))?;
        let res = stmt.query_row(params![thread_root_id], |row| row.get(0));
        match res {
            Ok(asker) => Ok(Some(asker)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(AppError::Store(e.to_string())),
        }
    }

    /// Records a thread escalation and sets the original root author as the thread's asker.
    pub fn record_thread_escalation(
        &self,
        thread_root_id: &str,
        asker_mxid: &str,
        escalated_by: &str,
        escalated_at: i64,
    ) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR IGNORE INTO thread_escalations (thread_root_id, asker_mxid, escalated_by, escalated_at)
             VALUES (?1, ?2, ?3, ?4)",
            params![thread_root_id, asker_mxid, escalated_by, escalated_at],
        )
        .map_err(|e| AppError::Store(format!("Failed to record thread escalation: {e}")))?;
        conn.execute(
            "INSERT OR IGNORE INTO thread_askers (thread_root_id, asker_mxid) VALUES (?1, ?2)",
            params![thread_root_id, asker_mxid],
        )
        .map_err(|e| AppError::Store(format!("Failed to record thread asker: {e}")))?;
        Ok(())
    }

    /// Retrieves a thread escalation record by thread root event ID.
    pub fn get_thread_escalation(
        &self,
        thread_root_id: &str,
    ) -> Result<Option<ThreadEscalationRecord>, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT thread_root_id, asker_mxid, escalated_by, escalated_at
                 FROM thread_escalations WHERE thread_root_id = ?1",
            )
            .map_err(|e| AppError::Store(e.to_string()))?;
        let res = stmt.query_row(params![thread_root_id], |row| {
            Ok(ThreadEscalationRecord {
                thread_root_id: row.get(0)?,
                asker_mxid: row.get(1)?,
                escalated_by: row.get(2)?,
                escalated_at: row.get(3)?,
            })
        });
        match res {
            Ok(rec) => Ok(Some(rec)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(AppError::Store(e.to_string())),
        }
    }

    /// Retrieves the escalated asker MXID for a thread root event ID, if escalated.
    pub fn get_thread_escalation_asker(
        &self,
        thread_root_id: &str,
    ) -> Result<Option<String>, AppError> {
        Ok(self
            .get_thread_escalation(thread_root_id)?
            .map(|r| r.asker_mxid))
    }

    /// Releases a thread escalation: deletes the `thread_escalations` row and resets
    /// `thread_askers.asker_mxid` to `escalated_by`.
    pub fn release_thread_escalation(&self, thread_root_id: &str) -> Result<bool, AppError> {
        let Some(rec) = self.get_thread_escalation(thread_root_id)? else {
            return Ok(false);
        };
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM thread_escalations WHERE thread_root_id = ?1",
            params![thread_root_id],
        )
        .map_err(|e| AppError::Store(format!("Failed to delete thread escalation: {e}")))?;
        conn.execute(
            "UPDATE thread_askers SET asker_mxid = ?2 WHERE thread_root_id = ?1",
            params![thread_root_id, rec.escalated_by],
        )
        .map_err(|e| AppError::Store(format!("Failed to reset thread asker on release: {e}")))?;
        Ok(true)
    }

    /// Records an event_id posted by the bot in a given thread.
    pub fn record_bot_message(
        &self,
        event_id: &str,
        thread_root_id: &str,
        now: i64,
    ) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO bot_messages (event_id, thread_root_id, timestamp) VALUES (?1, ?2, ?3)",
            params![event_id, thread_root_id, now],
        )
        .map_err(|e| AppError::Store(format!("Failed to record bot message: {e}")))?;
        Ok(())
    }

    /// Retrieves the thread_root_id for a message posted by the bot.
    pub fn get_bot_message_thread(&self, event_id: &str) -> Result<Option<String>, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT thread_root_id FROM bot_messages WHERE event_id = ?1")
            .map_err(|e| AppError::Store(e.to_string()))?;
        let res = stmt.query_row(params![event_id], |row| row.get(0));
        match res {
            Ok(thread) => Ok(Some(thread)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(AppError::Store(e.to_string())),
        }
    }

    /// Retrieves the latest bot message event_id in a thread.
    pub fn get_latest_bot_message_in_thread(
        &self,
        thread_root_id: &str,
    ) -> Result<Option<String>, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT event_id FROM bot_messages WHERE thread_root_id = ?1 ORDER BY timestamp DESC LIMIT 1")
            .map_err(|e| AppError::Store(e.to_string()))?;
        let res = stmt.query_row(params![thread_root_id], |row| row.get(0));
        match res {
            Ok(ev) => Ok(Some(ev)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(AppError::Store(e.to_string())),
        }
    }

    /// Records an event_id posted by the bot as an approval request in a thread.
    pub fn record_approval_request(
        &self,
        event_id: &str,
        thread_root_id: &str,
        now: i64,
    ) -> Result<(), AppError> {
        self.record_bot_message(event_id, thread_root_id, now)?;
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO approval_requests (event_id, thread_root_id, created_at) VALUES (?1, ?2, ?3)",
            params![event_id, thread_root_id, now],
        )
        .map_err(|e| AppError::Store(format!("Failed to record approval request: {e}")))?;
        Ok(())
    }

    /// Checks if a message event_id is an approval request posted by the bot.
    pub fn is_approval_request(&self, event_id: &str) -> Result<bool, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT 1 FROM approval_requests WHERE event_id = ?1")
            .map_err(|e| AppError::Store(e.to_string()))?;
        let exists = stmt
            .exists(params![event_id])
            .map_err(|e| AppError::Store(e.to_string()))?;
        Ok(exists)
    }

    /// Retrieves the thread_root_id for an approval request.
    pub fn get_approval_request_thread(&self, event_id: &str) -> Result<Option<String>, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT thread_root_id FROM approval_requests WHERE event_id = ?1")
            .map_err(|e| AppError::Store(e.to_string()))?;
        let res = stmt.query_row(params![event_id], |row| row.get(0));
        match res {
            Ok(thread) => Ok(Some(thread)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(AppError::Store(e.to_string())),
        }
    }

    /// Retrieves the latest approval request event_id in a thread.
    pub fn get_latest_approval_request_in_thread(
        &self,
        thread_root_id: &str,
    ) -> Result<Option<String>, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT event_id FROM approval_requests WHERE thread_root_id = ?1 ORDER BY created_at DESC, rowid DESC LIMIT 1")
            .map_err(|e| AppError::Store(e.to_string()))?;
        let res = stmt.query_row(params![thread_root_id], |row| row.get(0));
        match res {
            Ok(ev) => Ok(Some(ev)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(AppError::Store(e.to_string())),
        }
    }

    /// Returns true if the thread is engaged (has a recorded asker or bot message).
    pub fn is_thread_engaged(&self, thread_root_id: &str) -> Result<bool, AppError> {
        if self.get_thread_asker(thread_root_id)?.is_some() {
            return Ok(true);
        }
        if self
            .get_latest_bot_message_in_thread(thread_root_id)?
            .is_some()
        {
            return Ok(true);
        }
        Ok(false)
    }

    /// Records a control event if it has not already been recorded for this (message_id, user_mxid, control).
    /// Returns Ok(true) if newly inserted, or Ok(false) if debounced (duplicate).
    pub fn record_control_if_new(
        &self,
        message_id: &str,
        user_mxid: &str,
        control: &str,
        now: i64,
    ) -> Result<bool, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT 1 FROM control_events WHERE message_id = ?1 AND user_mxid = ?2 AND control = ?3")
            .map_err(|e| AppError::Store(e.to_string()))?;
        let exists = stmt
            .exists(params![message_id, user_mxid, control])
            .map_err(|e| AppError::Store(e.to_string()))?;
        if exists {
            return Ok(false);
        }
        conn.execute(
            "INSERT INTO control_events (message_id, user_mxid, control, timestamp) VALUES (?1, ?2, ?3, ?4)",
            params![message_id, user_mxid, control, now],
        )
        .map_err(|e| AppError::Store(format!("Failed to record control event: {e}")))?;
        Ok(true)
    }

    /// Checks whether an event ID has already been relayed.
    pub fn is_event_relayed(&self, event_id: &str) -> Result<bool, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT 1 FROM relayed_events WHERE event_id = ?1")
            .map_err(|e| AppError::Store(e.to_string()))?;
        let exists = stmt
            .exists(params![event_id])
            .map_err(|e| AppError::Store(e.to_string()))?;
        Ok(exists)
    }

    /// Records an event ID as relayed.
    pub fn record_event_relayed(&self, event_id: &str, now: i64) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR IGNORE INTO relayed_events (event_id, timestamp) VALUES (?1, ?2)",
            params![event_id, now],
        )
        .map_err(|e| AppError::Store(e.to_string()))?;
        Ok(())
    }

    /// Retrieves the thread cursor (last forwarded event ID, timestamp, optional session ID, and optional target ref) for a thread root.
    pub fn get_thread_cursor(
        &self,
        thread_root_id: &str,
    ) -> Result<Option<ThreadCursor>, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT cursor_event_id, forwarded_at, session_id, target_ref FROM thread_cursors WHERE thread_root_id = ?1")
            .map_err(|e| AppError::Store(e.to_string()))?;
        let res = stmt.query_row(params![thread_root_id], |row| {
            Ok(ThreadCursor {
                cursor_event_id: row.get(0)?,
                forwarded_at: row.get(1)?,
                session_id: row.get(2)?,
                target_ref: row.get(3)?,
            })
        });
        match res {
            Ok(cursor) => Ok(Some(cursor)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(AppError::Store(e.to_string())),
        }
    }

    /// Sets or updates the thread cursor for a thread root.
    pub fn set_thread_cursor(
        &self,
        thread_root_id: &str,
        cursor_event_id: &str,
        now: i64,
        session_id: Option<&str>,
    ) -> Result<(), AppError> {
        self.set_thread_cursor_with_target(thread_root_id, cursor_event_id, now, session_id, None)
    }

    /// Sets or updates the thread cursor for a thread root with an explicit target expert ref.
    pub fn set_thread_cursor_with_target(
        &self,
        thread_root_id: &str,
        cursor_event_id: &str,
        now: i64,
        session_id: Option<&str>,
        target_ref: Option<&str>,
    ) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO thread_cursors (thread_root_id, cursor_event_id, forwarded_at, session_id, target_ref) VALUES (?1, ?2, ?3, ?4, ?5)
             ON CONFLICT(thread_root_id) DO UPDATE SET cursor_event_id = ?2, forwarded_at = ?3, session_id = ?4, target_ref = ?5",
            params![thread_root_id, cursor_event_id, now, session_id, target_ref],
        )
        .map_err(|e| AppError::Store(e.to_string()))?;
        Ok(())
    }

    /// Records that a thread was promoted via owner `!trust`.
    pub fn promote_thread(
        &self,
        thread_root_id: &str,
        promoted_by: &str,
        now: i64,
    ) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO promoted_threads (thread_root_id, promoted_by, promoted_at) VALUES (?1, ?2, ?3)
             ON CONFLICT(thread_root_id) DO UPDATE SET promoted_by = ?2, promoted_at = ?3",
            params![thread_root_id, promoted_by, now],
        )
        .map_err(|e| AppError::Store(e.to_string()))?;
        Ok(())
    }

    /// Checks whether a thread has been promoted via owner `!trust`.
    pub fn is_thread_promoted(&self, thread_root_id: &str) -> Result<bool, AppError> {
        let conn = self.conn.lock().unwrap();
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM promoted_threads WHERE thread_root_id = ?1",
                params![thread_root_id],
                |row| row.get(0),
            )
            .map_err(|e| AppError::Store(e.to_string()))?;
        Ok(count > 0)
    }

    /// Records a forwarded Matrix message in forwarded_messages.
    pub fn record_forwarded_message(
        &self,
        record: &ForwardedMessageRecord,
    ) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO forwarded_messages (
                message_id, room_id, thread_root_id, event_id, sender_mxid,
                addressed, sent_at, ack_reaction_id, timeout_dm_sent, reply_count
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)",
            params![
                record.message_id,
                record.room_id,
                record.thread_root_id,
                record.event_id,
                record.sender_mxid,
                if record.addressed { 1 } else { 0 },
                record.sent_at,
                record.ack_reaction_id,
                if record.timeout_dm_sent { 1 } else { 0 },
                record.reply_count,
            ],
        )
        .map_err(|e| {
            AppError::Store(format!(
                "Failed to record forwarded message {}: {e}",
                record.message_id
            ))
        })?;
        Ok(())
    }

    /// Retrieves a forwarded message record by xmsg message_id.
    pub fn get_forwarded_message(
        &self,
        message_id: &str,
    ) -> Result<Option<ForwardedMessageRecord>, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT message_id, room_id, thread_root_id, event_id, sender_mxid,
                        addressed, sent_at, ack_reaction_id, timeout_dm_sent, reply_count
                 FROM forwarded_messages WHERE message_id = ?1",
            )
            .map_err(|e| AppError::Store(e.to_string()))?;

        let mut rows = stmt
            .query(params![message_id])
            .map_err(|e| AppError::Store(e.to_string()))?;

        if let Some(row) = rows.next().map_err(|e| AppError::Store(e.to_string()))? {
            let addressed_int: i64 = row.get(5).map_err(|e| AppError::Store(e.to_string()))?;
            let timeout_dm_int: i64 = row.get(8).map_err(|e| AppError::Store(e.to_string()))?;
            let reply_count_int: i64 = row.get(9).map_err(|e| AppError::Store(e.to_string()))?;

            Ok(Some(ForwardedMessageRecord {
                message_id: row.get(0).map_err(|e| AppError::Store(e.to_string()))?,
                room_id: row.get(1).map_err(|e| AppError::Store(e.to_string()))?,
                thread_root_id: row.get(2).map_err(|e| AppError::Store(e.to_string()))?,
                event_id: row.get(3).map_err(|e| AppError::Store(e.to_string()))?,
                sender_mxid: row.get(4).map_err(|e| AppError::Store(e.to_string()))?,
                addressed: addressed_int != 0,
                sent_at: row.get(6).map_err(|e| AppError::Store(e.to_string()))?,
                ack_reaction_id: row.get(7).map_err(|e| AppError::Store(e.to_string()))?,
                timeout_dm_sent: timeout_dm_int != 0,
                reply_count: reply_count_int as u32,
            }))
        } else {
            Ok(None)
        }
    }

    /// Increments the reply count for a forwarded message.
    pub fn increment_reply_count(&self, message_id: &str) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE forwarded_messages SET reply_count = reply_count + 1 WHERE message_id = ?1",
            params![message_id],
        )
        .map_err(|e| {
            AppError::Store(format!(
                "Failed to increment reply count for {message_id}: {e}"
            ))
        })?;
        Ok(())
    }

    /// Retrieves addressed, unanswered forwarded messages whose sent_at exceeds answer_timeout_secs.
    pub fn get_unanswered_timed_out_messages(
        &self,
        timeout_secs: u64,
        now_secs: i64,
    ) -> Result<Vec<ForwardedMessageRecord>, AppError> {
        let conn = self.conn.lock().unwrap();
        let cutoff = now_secs.saturating_sub(timeout_secs as i64);
        let mut stmt = conn
            .prepare(
                "SELECT message_id, room_id, thread_root_id, event_id, sender_mxid,
                        addressed, sent_at, ack_reaction_id, timeout_dm_sent, reply_count
                 FROM forwarded_messages
                 WHERE addressed = 1 AND reply_count = 0 AND timeout_dm_sent = 0 AND sent_at <= ?1
                 ORDER BY sent_at ASC",
            )
            .map_err(|e| AppError::Store(e.to_string()))?;

        let mut rows = stmt
            .query(params![cutoff])
            .map_err(|e| AppError::Store(e.to_string()))?;

        let mut results = Vec::new();
        while let Some(row) = rows.next().map_err(|e| AppError::Store(e.to_string()))? {
            let addressed_int: i64 = row.get(5).map_err(|e| AppError::Store(e.to_string()))?;
            let timeout_dm_int: i64 = row.get(8).map_err(|e| AppError::Store(e.to_string()))?;
            let reply_count_int: i64 = row.get(9).map_err(|e| AppError::Store(e.to_string()))?;

            results.push(ForwardedMessageRecord {
                message_id: row.get(0).map_err(|e| AppError::Store(e.to_string()))?,
                room_id: row.get(1).map_err(|e| AppError::Store(e.to_string()))?,
                thread_root_id: row.get(2).map_err(|e| AppError::Store(e.to_string()))?,
                event_id: row.get(3).map_err(|e| AppError::Store(e.to_string()))?,
                sender_mxid: row.get(4).map_err(|e| AppError::Store(e.to_string()))?,
                addressed: addressed_int != 0,
                sent_at: row.get(6).map_err(|e| AppError::Store(e.to_string()))?,
                ack_reaction_id: row.get(7).map_err(|e| AppError::Store(e.to_string()))?,
                timeout_dm_sent: timeout_dm_int != 0,
                reply_count: reply_count_int as u32,
            });
        }
        Ok(results)
    }

    /// Marks the timeout DM as sent for a message.
    pub fn mark_timeout_dm_sent(&self, message_id: &str) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE forwarded_messages SET timeout_dm_sent = 1 WHERE message_id = ?1",
            params![message_id],
        )
        .map_err(|e| {
            AppError::Store(format!(
                "Failed to mark timeout DM sent for {message_id}: {e}"
            ))
        })?;
        Ok(())
    }

    /// Records the ack reaction sent for a forward, which is recorded before the reaction.
    pub fn set_forward_ack_reaction(
        &self,
        message_id: &str,
        reaction_id: &str,
    ) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE forwarded_messages SET ack_reaction_id = ?2 WHERE message_id = ?1",
            params![message_id, reaction_id],
        )
        .map_err(|e| {
            AppError::Store(format!(
                "Failed to record the ack reaction for {message_id}: {e}"
            ))
        })?;
        Ok(())
    }

    /// Checks if a thread resync is allowed under the rate limit (at most one per 60s).
    /// If allowed, records the new resync timestamp and returns Ok(Ok(())).
    /// If throttled, returns Ok(Err(retry_after_secs)).
    pub fn check_and_record_thread_resync(
        &self,
        thread_root_id: &str,
        now: i64,
        window_secs: u64,
    ) -> Result<Result<(), u64>, AppError> {
        self.check_and_record_thread_resync_page(thread_root_id, 0, now, window_secs)
    }

    /// Checks if a paged thread resync is allowed under the rate limit (at most one resync sequence per `window_secs`).
    /// Advancing `offset > last_offset` within an active resync sequence is permitted and updates `last_offset`.
    /// Starting a new resync (`offset == 0`) or repeating an offset (`offset <= last_offset`) within `window_secs` is throttled.
    pub fn check_and_record_thread_resync_page(
        &self,
        thread_root_id: &str,
        offset: usize,
        now: i64,
        window_secs: u64,
    ) -> Result<Result<(), u64>, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT last_resync_at, last_offset FROM thread_resyncs WHERE thread_root_id = ?1",
            )
            .map_err(|e| AppError::Store(e.to_string()))?;
        let res = stmt.query_row(params![thread_root_id], |row| {
            let last_at: i64 = row.get(0)?;
            let last_off: i64 = row.get(1)?;
            Ok((last_at, last_off.max(0) as usize))
        });
        match res {
            Ok((last_resync_at, last_offset)) => {
                let elapsed = now.saturating_sub(last_resync_at);
                if elapsed < window_secs as i64 {
                    if offset > last_offset {
                        conn.execute(
                            "UPDATE thread_resyncs SET last_offset = ?2 WHERE thread_root_id = ?1",
                            params![thread_root_id, offset as i64],
                        )
                        .map_err(|e| AppError::Store(e.to_string()))?;
                        return Ok(Ok(()));
                    }
                    let retry_after = (window_secs as i64 - elapsed) as u64;
                    return Ok(Err(retry_after));
                }
            }
            Err(rusqlite::Error::QueryReturnedNoRows) => {}
            Err(e) => return Err(AppError::Store(e.to_string())),
        }

        conn.execute(
            "INSERT INTO thread_resyncs (thread_root_id, last_resync_at, last_offset) VALUES (?1, ?2, ?3)
             ON CONFLICT(thread_root_id) DO UPDATE SET last_resync_at = ?2, last_offset = ?3",
            params![thread_root_id, now, offset as i64],
        )
        .map_err(|e| AppError::Store(e.to_string()))?;
        Ok(Ok(()))
    }

    /// Checks if a thread context request is allowed under the sliding window rate limit
    /// (`max_count` per `window_secs` per `thread_root_id`).
    /// Returns `Ok(Ok(()))` if allowed, or `Ok(Err(retry_after_secs))` if throttled.
    pub fn check_and_record_context_rate_limit(
        &self,
        thread_root_id: &str,
        max_count: usize,
        window_secs: u64,
        now: i64,
    ) -> Result<Result<(), u64>, AppError> {
        let conn = self.conn.lock().unwrap();
        let cutoff = now.saturating_sub(window_secs as i64);

        let _ = conn.execute(
            "DELETE FROM context_rate_limits WHERE thread_root_id = ?1 AND timestamp <= ?2",
            params![thread_root_id, cutoff],
        );

        let mut stmt = conn
            .prepare(
                "SELECT timestamp FROM context_rate_limits
                 WHERE thread_root_id = ?1 AND timestamp > ?2
                 ORDER BY timestamp ASC",
            )
            .map_err(|e| AppError::Store(e.to_string()))?;
        let rows = stmt
            .query_map(params![thread_root_id, cutoff], |row| row.get::<_, i64>(0))
            .map_err(|e| AppError::Store(e.to_string()))?;

        let mut timestamps = Vec::new();
        for r in rows {
            timestamps.push(r.map_err(|e| AppError::Store(e.to_string()))?);
        }

        if timestamps.len() >= max_count {
            let oldest = timestamps.first().copied().unwrap_or(now);
            let retry_after = ((oldest + window_secs as i64).saturating_sub(now)).max(1) as u64;
            return Ok(Err(retry_after));
        }

        conn.execute(
            "INSERT INTO context_rate_limits (thread_root_id, timestamp) VALUES (?1, ?2)",
            params![thread_root_id, now],
        )
        .map_err(|e| AppError::Store(e.to_string()))?;

        Ok(Ok(()))
    }

    /// Records that `event_id` in `room_id` is a reply (`m.in_reply_to`) to `reply_to_event_id`.
    pub fn record_event_reply_target(
        &self,
        room_id: &str,
        event_id: &str,
        reply_to_event_id: &str,
    ) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO event_reply_targets (room_id, event_id, reply_to_event_id)
             VALUES (?1, ?2, ?3)",
            params![room_id, event_id, reply_to_event_id],
        )
        .map_err(|e| AppError::Store(e.to_string()))?;
        Ok(())
    }

    /// Retrieves the replied-to event ID for `event_id` in `room_id`, if recorded.
    pub fn get_event_reply_target(
        &self,
        room_id: &str,
        event_id: &str,
    ) -> Result<Option<String>, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT reply_to_event_id FROM event_reply_targets WHERE room_id = ?1 AND event_id = ?2",
            )
            .map_err(|e| AppError::Store(e.to_string()))?;
        match stmt.query_row(params![room_id, event_id], |row| row.get(0)) {
            Ok(target) => Ok(Some(target)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(AppError::Store(e.to_string())),
        }
    }

    /// Returns the count of rows across all tables in the store.
    pub fn total_row_count(&self) -> Result<usize, AppError> {
        let conn = self.conn.lock().unwrap();
        let tables = [
            "threads",
            "rate_limits",
            "bot_meta",
            "dm_rooms",
            "thread_askers",
            "bot_messages",
            "control_events",
            "relayed_events",
            "thread_cursors",
            "forwarded_messages",
            "thread_resyncs",
            "solicited_threads",
            "guard_retries",
            "bot_reply_events",
            "thread_escalations",
        ];
        let mut total = 0;
        for table in tables {
            let query = format!("SELECT COUNT(*) FROM {}", table);
            let count: usize = conn
                .query_row(&query, [], |row| row.get(0))
                .map_err(|e| AppError::Store(e.to_string()))?;
            total += count;
        }
        Ok(total)
    }

    pub fn bind_solicited_thread(
        &self,
        root_event_id: &str,
        room_id: &str,
        request_message_id: &str,
        opened_at: i64,
    ) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO solicited_threads (root_event_id, room_id, request_message_id, opened_at, push_failed_dm_sent)
             VALUES (?1, ?2, ?3, ?4, 0)",
            params![root_event_id, room_id, request_message_id, opened_at],
        )
        .map_err(|e| AppError::Store(format!("Failed to bind solicited thread: {e}")))?;
        Ok(())
    }

    pub fn get_solicited_thread(
        &self,
        root_event_id: &str,
    ) -> Result<Option<SolicitedThreadRecord>, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT root_event_id, room_id, request_message_id, opened_at, push_failed_dm_sent
                 FROM solicited_threads WHERE root_event_id = ?1",
            )
            .map_err(|e| AppError::Store(format!("Failed to prepare get_solicited_thread: {e}")))?;

        let mut rows = stmt
            .query(params![root_event_id])
            .map_err(|e| AppError::Store(format!("Failed to query get_solicited_thread: {e}")))?;

        if let Some(row) = rows.next().map_err(|e| AppError::Store(e.to_string()))? {
            let push_failed_int: i64 = row.get(4).map_err(|e| AppError::Store(e.to_string()))?;
            Ok(Some(SolicitedThreadRecord {
                root_event_id: row.get(0).map_err(|e| AppError::Store(e.to_string()))?,
                room_id: row.get(1).map_err(|e| AppError::Store(e.to_string()))?,
                request_message_id: row.get(2).map_err(|e| AppError::Store(e.to_string()))?,
                opened_at: row.get(3).map_err(|e| AppError::Store(e.to_string()))?,
                push_failed_dm_sent: push_failed_int != 0,
            }))
        } else {
            Ok(None)
        }
    }

    pub fn unbind_solicited_thread(&self, root_event_id: &str) -> Result<bool, AppError> {
        let conn = self.conn.lock().unwrap();
        let rows = conn
            .execute(
                "DELETE FROM solicited_threads WHERE root_event_id = ?1",
                params![root_event_id],
            )
            .map_err(|e| AppError::Store(format!("Failed to unbind solicited thread: {e}")))?;
        Ok(rows > 0)
    }

    pub fn has_solicited_thread_push_failure_dm_sent(
        &self,
        root_event_id: &str,
    ) -> Result<bool, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT push_failed_dm_sent FROM solicited_threads WHERE root_event_id = ?1")
            .map_err(|e| AppError::Store(e.to_string()))?;
        let mut rows = stmt
            .query(params![root_event_id])
            .map_err(|e| AppError::Store(e.to_string()))?;
        if let Some(row) = rows.next().map_err(|e| AppError::Store(e.to_string()))? {
            let sent: i64 = row.get(0).map_err(|e| AppError::Store(e.to_string()))?;
            Ok(sent != 0)
        } else {
            Ok(false)
        }
    }

    pub fn set_solicited_thread_push_failure_dm_sent(
        &self,
        root_event_id: &str,
    ) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE solicited_threads SET push_failed_dm_sent = 1 WHERE root_event_id = ?1",
            params![root_event_id],
        )
        .map_err(|e| AppError::Store(e.to_string()))?;
        Ok(())
    }

    pub fn record_guard_retry(
        &self,
        event_id: &str,
        room_id: &str,
        thread_root_id: &str,
        now_secs: i64,
    ) -> Result<usize, AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO guard_retries (event_id, room_id, thread_root_id, attempts, last_attempt_at, failed_dm_sent)
             VALUES (?1, ?2, ?3, 1, ?4, 0)
             ON CONFLICT(event_id) DO UPDATE SET
                attempts = attempts + 1,
                last_attempt_at = ?4",
            params![event_id, room_id, thread_root_id, now_secs],
        )
        .map_err(|e| AppError::Store(format!("Failed to record guard retry: {e}")))?;

        let mut stmt = conn
            .prepare("SELECT attempts FROM guard_retries WHERE event_id = ?1")
            .map_err(|e| AppError::Store(e.to_string()))?;
        let attempts: i64 = stmt
            .query_row(params![event_id], |row| row.get(0))
            .map_err(|e| AppError::Store(e.to_string()))?;
        Ok(attempts as usize)
    }

    pub fn get_guard_retries(&self, event_id: &str) -> Result<Option<usize>, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT attempts FROM guard_retries WHERE event_id = ?1")
            .map_err(|e| AppError::Store(e.to_string()))?;
        let mut rows = stmt
            .query(params![event_id])
            .map_err(|e| AppError::Store(e.to_string()))?;
        if let Some(row) = rows.next().map_err(|e| AppError::Store(e.to_string()))? {
            let attempts: i64 = row.get(0).map_err(|e| AppError::Store(e.to_string()))?;
            Ok(Some(attempts as usize))
        } else {
            Ok(None)
        }
    }

    pub fn has_guard_failure_dm_sent(&self, event_id: &str) -> Result<bool, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT failed_dm_sent FROM guard_retries WHERE event_id = ?1")
            .map_err(|e| AppError::Store(e.to_string()))?;
        let mut rows = stmt
            .query(params![event_id])
            .map_err(|e| AppError::Store(e.to_string()))?;
        if let Some(row) = rows.next().map_err(|e| AppError::Store(e.to_string()))? {
            let sent: i64 = row.get(0).map_err(|e| AppError::Store(e.to_string()))?;
            Ok(sent != 0)
        } else {
            Ok(false)
        }
    }

    pub fn set_guard_failure_dm_sent(&self, event_id: &str) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE guard_retries SET failed_dm_sent = 1 WHERE event_id = ?1",
            params![event_id],
        )
        .map_err(|e| AppError::Store(e.to_string()))?;
        Ok(())
    }

    pub fn clear_guard_retries(&self, event_id: &str) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM guard_retries WHERE event_id = ?1",
            params![event_id],
        )
        .map_err(|e| AppError::Store(e.to_string()))?;
        Ok(())
    }

    /// Checks whether a fail-open guard outage DM may be sent at `now_secs` under `window_secs`.
    /// If no outage DM was sent within `window_secs`, records `now_secs` in `bot_meta` and returns `Ok(true)`.
    /// Otherwise returns `Ok(false)`.
    pub fn check_and_record_guard_outage_dm(
        &self,
        now_secs: i64,
        window_secs: u64,
    ) -> Result<bool, AppError> {
        let conn = self.conn.lock().unwrap();
        let last_dm_opt: Option<i64> = match conn.query_row(
            "SELECT value FROM bot_meta WHERE key = 'guard_outage_last_dm_at'",
            [],
            |row| row.get::<_, String>(0),
        ) {
            Ok(val_str) => val_str.parse::<i64>().ok(),
            Err(rusqlite::Error::QueryReturnedNoRows) => None,
            Err(e) => return Err(AppError::Store(e.to_string())),
        };

        if let Some(last_dm) = last_dm_opt {
            if now_secs.saturating_sub(last_dm) < window_secs as i64 {
                return Ok(false);
            }
        }

        conn.execute(
            "INSERT INTO bot_meta (key, value) VALUES ('guard_outage_last_dm_at', ?1)
             ON CONFLICT(key) DO UPDATE SET value = ?1",
            params![now_secs.to_string()],
        )
        .map_err(|e| AppError::Store(e.to_string()))?;
        Ok(true)
    }

    pub fn get_inbox_retries(&self, message_id: &str) -> Result<Option<(usize, i64)>, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT attempts, last_attempt_at FROM inbox_retries WHERE message_id = ?1")
            .map_err(|e| AppError::Store(e.to_string()))?;
        let res = stmt.query_row(params![message_id], |row| {
            let attempts: usize = row.get(0)?;
            let last_attempt_at: i64 = row.get(1)?;
            Ok((attempts, last_attempt_at))
        });
        match res {
            Ok(pair) => Ok(Some(pair)),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(AppError::Store(e.to_string())),
        }
    }

    pub fn record_inbox_retry(
        &self,
        message_id: &str,
        attempts: usize,
        now: i64,
    ) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO inbox_retries (message_id, attempts, last_attempt_at)
             VALUES (?1, ?2, ?3)
             ON CONFLICT(message_id) DO UPDATE SET attempts = ?2, last_attempt_at = ?3",
            params![message_id, attempts, now],
        )
        .map_err(|e| AppError::Store(e.to_string()))?;
        Ok(())
    }

    pub fn clear_inbox_retries(&self, message_id: &str) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM inbox_retries WHERE message_id = ?1",
            params![message_id],
        )
        .map_err(|e| AppError::Store(e.to_string()))?;
        Ok(())
    }

    /// Records the recipient session ID for a forwarded Matrix message.
    pub fn set_forward_session(
        &self,
        message_id: &str,
        session_id: Option<&str>,
    ) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE forwarded_messages SET session_id = ?2 WHERE message_id = ?1",
            params![message_id, session_id],
        )
        .map_err(|e| {
            AppError::Store(format!(
                "Failed to record recipient session for {message_id}: {e}"
            ))
        })?;
        Ok(())
    }

    /// Retrieves the recipient session ID recorded for a forwarded Matrix message.
    pub fn get_forward_session(&self, message_id: &str) -> Result<Option<String>, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT session_id FROM forwarded_messages WHERE message_id = ?1")
            .map_err(|e| AppError::Store(e.to_string()))?;
        let res = stmt.query_row(params![message_id], |row| row.get::<_, Option<String>>(0));
        match res {
            Ok(sess) => Ok(sess),
            Err(rusqlite::Error::QueryReturnedNoRows) => Ok(None),
            Err(e) => Err(AppError::Store(e.to_string())),
        }
    }

    /// Records the Matrix event posted for an xmsg reply message ID, along with its authoring
    /// principal and the Matrix sender MXID of the forward the reply answered.
    pub fn record_bot_reply_event(&self, record: &BotReplyEventRecord) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT OR REPLACE INTO bot_reply_events (
                reply_message_id, room_id, event_id, thread_root_id, author_principal, answered_mxid, created_at
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
            params![
                record.reply_message_id,
                record.room_id,
                record.event_id,
                record.thread_root_id,
                record.author_principal,
                record.answered_mxid,
                record.created_at,
            ],
        )
        .map_err(|e| {
            AppError::Store(format!(
                "Failed to record bot reply event {}: {e}",
                record.reply_message_id
            ))
        })?;
        Ok(())
    }

    /// Looks up the Matrix event posted for an xmsg reply message ID.
    pub fn get_bot_reply_event(
        &self,
        reply_message_id: &str,
    ) -> Result<Option<BotReplyEventRecord>, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT reply_message_id, room_id, event_id, thread_root_id, author_principal, answered_mxid, created_at
                 FROM bot_reply_events WHERE reply_message_id = ?1",
            )
            .map_err(|e| AppError::Store(e.to_string()))?;

        let mut rows = stmt
            .query(params![reply_message_id])
            .map_err(|e| AppError::Store(e.to_string()))?;

        if let Some(row) = rows.next().map_err(|e| AppError::Store(e.to_string()))? {
            Ok(Some(BotReplyEventRecord {
                reply_message_id: row.get(0).map_err(|e| AppError::Store(e.to_string()))?,
                room_id: row.get(1).map_err(|e| AppError::Store(e.to_string()))?,
                event_id: row.get(2).map_err(|e| AppError::Store(e.to_string()))?,
                thread_root_id: row.get(3).map_err(|e| AppError::Store(e.to_string()))?,
                author_principal: row.get(4).map_err(|e| AppError::Store(e.to_string()))?,
                answered_mxid: row.get(5).map_err(|e| AppError::Store(e.to_string()))?,
                created_at: row.get(6).map_err(|e| AppError::Store(e.to_string()))?,
            }))
        } else {
            Ok(None)
        }
    }

    pub fn record_forward_retry_pending(
        &self,
        payload: &PendingForwardPayload,
        now_secs: i64,
        attempts: usize,
    ) -> Result<ForwardRetryRecord, AppError> {
        let payload_json = serde_json::to_string(payload)
            .map_err(|e| AppError::Store(format!("Failed to serialize forward retry payload: {e}")))?;
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "INSERT INTO forward_retries (
                event_id, room_id, thread_root_id, sender_mxid, payload_json,
                first_attempt_at, last_attempt_at, attempts, notice_sent
            ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?6, ?7, 0)
            ON CONFLICT(event_id) DO UPDATE SET
                payload_json = ?5,
                last_attempt_at = ?6,
                attempts = ?7",
            params![
                payload.claim_id,
                payload.room_id,
                payload.thread_root_id,
                payload.sender_mxid,
                payload_json,
                now_secs,
                attempts as i64,
            ],
        )
        .map_err(|e| AppError::Store(format!("Failed to record forward retry: {e}")))?;
        drop(conn);
        self.get_forward_retry(&payload.claim_id)?
            .ok_or_else(|| AppError::Store("Missing forward retry row after upsert".to_string()))
    }

    pub fn get_forward_retry(
        &self,
        event_id: &str,
    ) -> Result<Option<ForwardRetryRecord>, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT event_id, room_id, thread_root_id, sender_mxid, payload_json,
                        first_attempt_at, last_attempt_at, attempts, notice_sent,
                        no_listener_reaction_id
                 FROM forward_retries WHERE event_id = ?1",
            )
            .map_err(|e| AppError::Store(e.to_string()))?;
        let mut rows = stmt
            .query(params![event_id])
            .map_err(|e| AppError::Store(e.to_string()))?;
        if let Some(row) = rows.next().map_err(|e| AppError::Store(e.to_string()))? {
            let payload_json: String = row.get(4).map_err(|e| AppError::Store(e.to_string()))?;
            let payload: PendingForwardPayload = serde_json::from_str(&payload_json).map_err(|e| {
                AppError::Store(format!("Failed to deserialize forward retry payload: {e}"))
            })?;
            let attempts: i64 = row.get(7).map_err(|e| AppError::Store(e.to_string()))?;
            let notice_sent: i64 = row.get(8).map_err(|e| AppError::Store(e.to_string()))?;
            Ok(Some(ForwardRetryRecord {
                event_id: row.get(0).map_err(|e| AppError::Store(e.to_string()))?,
                room_id: row.get(1).map_err(|e| AppError::Store(e.to_string()))?,
                thread_root_id: row.get(2).map_err(|e| AppError::Store(e.to_string()))?,
                sender_mxid: row.get(3).map_err(|e| AppError::Store(e.to_string()))?,
                payload,
                first_attempt_at: row.get(5).map_err(|e| AppError::Store(e.to_string()))?,
                last_attempt_at: row.get(6).map_err(|e| AppError::Store(e.to_string()))?,
                attempts: attempts.max(0) as usize,
                notice_sent: notice_sent != 0,
                no_listener_reaction_id: row.get(9).map_err(|e| AppError::Store(e.to_string()))?,
            }))
        } else {
            Ok(None)
        }
    }

    pub fn get_forward_retries_count(&self, event_id: &str) -> Result<Option<usize>, AppError> {
        Ok(self.get_forward_retry(event_id)?.map(|r| r.attempts))
    }

    pub fn has_forward_failure_notice_sent(&self, event_id: &str) -> Result<bool, AppError> {
        Ok(self
            .get_forward_retry(event_id)?
            .is_some_and(|r| r.notice_sent))
    }

    pub fn mark_forward_failure_notice_sent(
        &self,
        event_id: &str,
        now_secs: i64,
    ) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE forward_retries SET notice_sent = 1, last_attempt_at = ?2 WHERE event_id = ?1",
            params![event_id, now_secs],
        )
        .map_err(|e| AppError::Store(e.to_string()))?;
        Ok(())
    }

    pub fn clear_forward_retries(&self, event_id: &str) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "DELETE FROM forward_retries WHERE event_id = ?1 AND notice_sent = 0",
            params![event_id],
        )
        .map_err(|e| AppError::Store(e.to_string()))?;
        Ok(())
    }

    pub fn set_forward_retry_no_listener_reaction(
        &self,
        event_id: &str,
        reaction_id: &str,
    ) -> Result<(), AppError> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE forward_retries SET no_listener_reaction_id = ?1 WHERE event_id = ?2",
            params![reaction_id, event_id],
        )
        .map_err(|e| AppError::Store(e.to_string()))?;
        Ok(())
    }

    pub fn list_pending_forward_retries(&self) -> Result<Vec<ForwardRetryRecord>, AppError> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT event_id, room_id, thread_root_id, sender_mxid, payload_json,
                        first_attempt_at, last_attempt_at, attempts, notice_sent,
                        no_listener_reaction_id
                 FROM forward_retries
                 WHERE notice_sent = 0
                 ORDER BY first_attempt_at ASC, event_id ASC",
            )
            .map_err(|e| AppError::Store(e.to_string()))?;
        let mut rows = stmt.query([]).map_err(|e| AppError::Store(e.to_string()))?;
        let mut results = Vec::new();
        while let Some(row) = rows.next().map_err(|e| AppError::Store(e.to_string()))? {
            let payload_json: String = row.get(4).map_err(|e| AppError::Store(e.to_string()))?;
            let payload: PendingForwardPayload = serde_json::from_str(&payload_json).map_err(|e| {
                AppError::Store(format!("Failed to deserialize forward retry payload: {e}"))
            })?;
            let attempts: i64 = row.get(7).map_err(|e| AppError::Store(e.to_string()))?;
            let notice_sent: i64 = row.get(8).map_err(|e| AppError::Store(e.to_string()))?;
            results.push(ForwardRetryRecord {
                event_id: row.get(0).map_err(|e| AppError::Store(e.to_string()))?,
                room_id: row.get(1).map_err(|e| AppError::Store(e.to_string()))?,
                thread_root_id: row.get(2).map_err(|e| AppError::Store(e.to_string()))?,
                sender_mxid: row.get(3).map_err(|e| AppError::Store(e.to_string()))?,
                payload,
                first_attempt_at: row.get(5).map_err(|e| AppError::Store(e.to_string()))?,
                last_attempt_at: row.get(6).map_err(|e| AppError::Store(e.to_string()))?,
                attempts: attempts.max(0) as usize,
                notice_sent: notice_sent != 0,
                no_listener_reaction_id: row.get(9).map_err(|e| AppError::Store(e.to_string()))?,
            });
        }
        Ok(results)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct PendingForwardPayload {
    pub room_id: String,
    pub thread_root_id: String,
    pub claim_id: String,
    pub reaction_target_id: String,
    pub trigger_event_id: String,
    pub sender_mxid: String,
    pub mapped_sender: String,
    pub target_expert_ref: String,
    pub envelope: String,
    pub is_addressed: bool,
    pub is_delta: bool,
    pub cursor_session_id: Option<String>,
    pub rebootstrap_envelope: Option<String>,
    pub escalation_root_author: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForwardRetryRecord {
    pub event_id: String,
    pub room_id: String,
    pub thread_root_id: String,
    pub sender_mxid: String,
    pub payload: PendingForwardPayload,
    pub first_attempt_at: i64,
    pub last_attempt_at: i64,
    pub attempts: usize,
    pub notice_sent: bool,
    pub no_listener_reaction_id: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadEscalationRecord {
    pub thread_root_id: String,
    pub asker_mxid: String,
    pub escalated_by: String,
    pub escalated_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BotReplyEventRecord {
    pub reply_message_id: String,
    pub room_id: String,
    pub event_id: String,
    pub thread_root_id: String,
    pub author_principal: String,
    pub answered_mxid: String,
    pub created_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SolicitedThreadRecord {
    pub root_event_id: String,
    pub room_id: String,
    pub request_message_id: String,
    pub opened_at: i64,
    pub push_failed_dm_sent: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ThreadCursor {
    pub cursor_event_id: String,
    pub forwarded_at: i64,
    pub session_id: Option<String>,
    pub target_ref: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForwardedMessageRecord {
    pub message_id: String,
    pub room_id: String,
    pub thread_root_id: String,
    pub event_id: String,
    pub sender_mxid: String,
    pub addressed: bool,
    pub sent_at: i64,
    pub ack_reaction_id: Option<String>,
    pub timeout_dm_sent: bool,
    pub reply_count: u32,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_thread_message_storage() {
        let store = Store::new_in_memory().unwrap();
        store
            .record_thread_message("$root_1", "msg_100", 1000)
            .unwrap();
        store
            .record_thread_message("$root_1", "msg_101", 1010)
            .unwrap();

        let msgs = store.get_thread_messages("$root_1").unwrap();
        assert_eq!(msgs, vec!["msg_100", "msg_101"]);

        let empty = store.get_thread_messages("$nonexistent").unwrap();
        assert!(empty.is_empty());
    }

    #[test]
    fn test_rate_limiting_sliding_window() {
        let store = Store::new_in_memory().unwrap();
        let user = "@alice:example.org";

        for t in 0..5 {
            store.check_and_record_rate_limit(user, 5, 60, t).unwrap();
        }

        // 6th attempt within window fails
        let err = store.check_and_record_rate_limit(user, 5, 60, 10);
        assert!(matches!(err, Err(AppError::RateLimitExceeded(_))));

        // Attempt after window (t = 61) succeeds (since cutoff = 1, t = 0 expired)
        assert!(store.check_and_record_rate_limit(user, 5, 60, 61).is_ok());
    }

    #[test]
    fn test_dm_room_caching() {
        let store = Store::new_in_memory().unwrap();
        assert_eq!(store.get_dm_room("@owner:example.org").unwrap(), None);

        store
            .set_dm_room("@owner:example.org", "!dm_123:example.org", 1000)
            .unwrap();
        assert_eq!(
            store.get_dm_room("@owner:example.org").unwrap(),
            Some("!dm_123:example.org".to_string())
        );

        store
            .set_dm_room("@owner:example.org", "!dm_456:example.org", 2000)
            .unwrap();
        assert_eq!(
            store.get_dm_room("@owner:example.org").unwrap(),
            Some("!dm_456:example.org".to_string())
        );
    }

    #[test]
    #[cfg(unix)]
    fn test_store_file_permissions_0600() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let db_path = tmp.path().join("test_perms.db");
        let _store = Store::new(&db_path).unwrap();
        let mode = std::fs::metadata(&db_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o600, "Created SQLite database must have 0600 mode");
    }

    #[test]
    fn test_relayed_events_tracking() {
        let store = Store::new_in_memory().unwrap();
        assert!(!store.is_event_relayed("$ev_1").unwrap());

        store.record_event_relayed("$ev_1", 1000).unwrap();
        assert!(store.is_event_relayed("$ev_1").unwrap());

        // Repeated record is idempotent
        store.record_event_relayed("$ev_1", 2000).unwrap();
        assert!(store.is_event_relayed("$ev_1").unwrap());
        assert!(!store.is_event_relayed("$ev_2").unwrap());
    }

    #[test]
    fn test_total_row_count() {
        let store = Store::new_in_memory().unwrap();
        assert_eq!(store.total_row_count().unwrap(), 0);
        store.record_event_relayed("$ev_1", 1000).unwrap();
        assert_eq!(store.total_row_count().unwrap(), 1);
    }

    #[test]
    fn test_thread_cursor_storage() {
        let store = Store::new_in_memory().unwrap();
        assert_eq!(store.get_thread_cursor("$root_1").unwrap(), None);

        store
            .set_thread_cursor("$root_1", "$ev_1", 1000, Some("sess_1"))
            .unwrap();
        let cursor = store.get_thread_cursor("$root_1").unwrap().unwrap();
        assert_eq!(cursor.cursor_event_id, "$ev_1");
        assert_eq!(cursor.forwarded_at, 1000);
        assert_eq!(cursor.session_id.as_deref(), Some("sess_1"));

        // Update cursor with new session
        store
            .set_thread_cursor("$root_1", "$ev_2", 2000, Some("sess_2"))
            .unwrap();
        let updated = store.get_thread_cursor("$root_1").unwrap().unwrap();
        assert_eq!(updated.cursor_event_id, "$ev_2");
        assert_eq!(updated.forwarded_at, 2000);
        assert_eq!(updated.session_id.as_deref(), Some("sess_2"));
    }

    #[test]
    fn test_thread_cursor_migration_from_unversioned() {
        let conn = rusqlite::Connection::open_in_memory().unwrap();
        // Create table without session_id column (pre-M16)
        conn.execute_batch(
            "CREATE TABLE thread_cursors (
                thread_root_id TEXT PRIMARY KEY,
                cursor_event_id TEXT NOT NULL,
                forwarded_at INTEGER NOT NULL
            );
            INSERT INTO thread_cursors VALUES ('$root_old', '$ev_old', 500);",
        )
        .unwrap();

        let store = Store {
            conn: Mutex::new(conn),
            forward_gate: Default::default(),
        };
        store.init_schema().unwrap();

        let cursor = store.get_thread_cursor("$root_old").unwrap().unwrap();
        assert_eq!(cursor.cursor_event_id, "$ev_old");
        assert_eq!(cursor.forwarded_at, 500);
        assert_eq!(cursor.session_id, None);
    }

    #[test]
    fn test_forwarded_messages_storage() {
        let store = Store::new_in_memory().unwrap();
        assert_eq!(store.get_forwarded_message("01MSG1").unwrap(), None);

        let rec = ForwardedMessageRecord {
            message_id: "01MSG1".to_string(),
            room_id: "!room1:example.org".to_string(),
            thread_root_id: "$root1".to_string(),
            event_id: "$ev1".to_string(),
            sender_mxid: "@alice:example.org".to_string(),
            addressed: true,
            sent_at: 1000,
            ack_reaction_id: Some("$ack1".to_string()),
            timeout_dm_sent: false,
            reply_count: 0,
        };
        store.record_forwarded_message(&rec).unwrap();

        let fetched = store.get_forwarded_message("01MSG1").unwrap().unwrap();
        assert_eq!(fetched, rec);

        // Increment reply count
        store.increment_reply_count("01MSG1").unwrap();
        let fetched2 = store.get_forwarded_message("01MSG1").unwrap().unwrap();
        assert_eq!(fetched2.reply_count, 1);
    }

    #[test]
    fn test_unanswered_timeout_sweep() {
        let store = Store::new_in_memory().unwrap();
        let rec1 = ForwardedMessageRecord {
            message_id: "01MSG1".to_string(),
            room_id: "!room:example.org".to_string(),
            thread_root_id: "$root1".to_string(),
            event_id: "$ev1".to_string(),
            sender_mxid: "@alice:example.org".to_string(),
            addressed: true,
            sent_at: 1000,
            ack_reaction_id: None,
            timeout_dm_sent: false,
            reply_count: 0,
        };
        let rec_unaddressed = ForwardedMessageRecord {
            message_id: "01MSG2".to_string(),
            room_id: "!room:example.org".to_string(),
            thread_root_id: "$root2".to_string(),
            event_id: "$ev2".to_string(),
            sender_mxid: "@bob:example.org".to_string(),
            addressed: false,
            sent_at: 1000,
            ack_reaction_id: None,
            timeout_dm_sent: false,
            reply_count: 0,
        };
        let rec_replied = ForwardedMessageRecord {
            message_id: "01MSG3".to_string(),
            room_id: "!room:example.org".to_string(),
            thread_root_id: "$root3".to_string(),
            event_id: "$ev3".to_string(),
            sender_mxid: "@carol:example.org".to_string(),
            addressed: true,
            sent_at: 1000,
            ack_reaction_id: None,
            timeout_dm_sent: false,
            reply_count: 1,
        };
        store.record_forwarded_message(&rec1).unwrap();
        store.record_forwarded_message(&rec_unaddressed).unwrap();
        store.record_forwarded_message(&rec_replied).unwrap();

        // At t=1200 (timeout 300s): not yet timed out
        let timed_out_early = store.get_unanswered_timed_out_messages(300, 1200).unwrap();
        assert!(timed_out_early.is_empty());

        // At t=1300: rec1 is timed out (addressed, 0 replies, no DM sent)
        let timed_out = store.get_unanswered_timed_out_messages(300, 1300).unwrap();
        assert_eq!(timed_out.len(), 1);
        assert_eq!(timed_out[0].message_id, "01MSG1");

        // Mark timeout DM sent
        store.mark_timeout_dm_sent("01MSG1").unwrap();
        let swept_again = store.get_unanswered_timed_out_messages(300, 1300).unwrap();
        assert!(
            swept_again.is_empty(),
            "Already marked timeout DM must not be returned again"
        );
    }

    #[test]
    fn test_check_and_record_thread_resync() {
        let store = Store::new_in_memory().unwrap();
        let thread_id = "$root_resync_test";

        // First resync succeeds
        let res1 = store
            .check_and_record_thread_resync(thread_id, 1000, 60)
            .unwrap();
        assert_eq!(res1, Ok(()));

        // Immediate second resync within 60s is throttled (retry_after = 60 - 10 = 50s at t=1010)
        let res2 = store
            .check_and_record_thread_resync(thread_id, 1010, 60)
            .unwrap();
        assert_eq!(res2, Err(50));

        // Resync after 60s window (at t=1060) succeeds
        let res3 = store
            .check_and_record_thread_resync(thread_id, 1060, 60)
            .unwrap();
        assert_eq!(res3, Ok(()));

        // Different thread is independent
        let res_diff = store
            .check_and_record_thread_resync("$other_root", 1061, 60)
            .unwrap();
        assert_eq!(res_diff, Ok(()));
    }

    #[test]
    fn test_solicited_threads_crud() {
        let store = Store::new_in_memory().unwrap();
        let root = "$root_solicited";
        let room = "!room:example.org";
        let req_msg = "01M15REQ";

        assert!(store.get_solicited_thread(root).unwrap().is_none());

        store
            .bind_solicited_thread(root, room, req_msg, 1000)
            .unwrap();
        let rec = store
            .get_solicited_thread(root)
            .unwrap()
            .expect("record must exist");
        assert_eq!(rec.root_event_id, root);
        assert_eq!(rec.room_id, room);
        assert_eq!(rec.request_message_id, req_msg);
        assert_eq!(rec.opened_at, 1000);
        assert!(!rec.push_failed_dm_sent);

        assert!(!store
            .has_solicited_thread_push_failure_dm_sent(root)
            .unwrap());
        store
            .set_solicited_thread_push_failure_dm_sent(root)
            .unwrap();
        assert!(store
            .has_solicited_thread_push_failure_dm_sent(root)
            .unwrap());

        let unbound = store.unbind_solicited_thread(root).unwrap();
        assert!(unbound);
        assert!(store.get_solicited_thread(root).unwrap().is_none());
        assert!(!store.unbind_solicited_thread(root).unwrap());
    }

    #[test]
    fn test_guard_retries_crud() {
        let store = Store::new_in_memory().unwrap();
        let ev = "$ev_guard_retry";
        let room = "!room:example.org";
        let root = "$root_guard";

        assert_eq!(store.get_guard_retries(ev).unwrap(), None);

        let att1 = store.record_guard_retry(ev, room, root, 1000).unwrap();
        assert_eq!(att1, 1);
        assert_eq!(store.get_guard_retries(ev).unwrap(), Some(1));

        let att2 = store.record_guard_retry(ev, room, root, 1010).unwrap();
        assert_eq!(att2, 2);
        assert_eq!(store.get_guard_retries(ev).unwrap(), Some(2));

        assert!(!store.has_guard_failure_dm_sent(ev).unwrap());
        store.set_guard_failure_dm_sent(ev).unwrap();
        assert!(store.has_guard_failure_dm_sent(ev).unwrap());

        store.clear_guard_retries(ev).unwrap();
        assert_eq!(store.get_guard_retries(ev).unwrap(), None);
    }

    #[test]
    fn test_inbox_retries_crud() {
        let store = Store::new_in_memory().unwrap();
        let msg_id = "01M20DELIVERY1";

        assert_eq!(store.get_inbox_retries(msg_id).unwrap(), None);

        store.record_inbox_retry(msg_id, 1, 1000).unwrap();
        assert_eq!(store.get_inbox_retries(msg_id).unwrap(), Some((1, 1000)));

        store.record_inbox_retry(msg_id, 2, 1005).unwrap();
        assert_eq!(store.get_inbox_retries(msg_id).unwrap(), Some((2, 1005)));

        store.clear_inbox_retries(msg_id).unwrap();
        assert_eq!(store.get_inbox_retries(msg_id).unwrap(), None);
    }

    #[test]
    fn test_guard_outage_dm_window() {
        let store = Store::new_in_memory().unwrap();
        assert!(store.check_and_record_guard_outage_dm(1000, 3600).unwrap());
        assert!(!store.check_and_record_guard_outage_dm(1010, 3600).unwrap());
        assert!(!store.check_and_record_guard_outage_dm(4599, 3600).unwrap());
        assert!(store.check_and_record_guard_outage_dm(4600, 3600).unwrap());
        assert!(!store.check_and_record_guard_outage_dm(4605, 3600).unwrap());
    }

    #[cfg(unix)]
    #[test]
    fn test_store_new_creates_missing_parent_dir_with_0700_and_db_0600() {
        use std::os::unix::fs::PermissionsExt;
        let tmp = tempfile::tempdir().unwrap();
        let nested_dir = tmp.path().join("state").join("matrix-xmsg");
        let db_path = nested_dir.join("matrix-xmsg.db");
        assert!(!nested_dir.exists());

        let _store = Store::new(&db_path).unwrap();
        assert!(nested_dir.exists());
        assert!(db_path.exists());

        let dir_mode = std::fs::metadata(&nested_dir).unwrap().permissions().mode() & 0o777;
        let db_mode = std::fs::metadata(&db_path).unwrap().permissions().mode() & 0o777;
        assert_eq!(dir_mode, 0o700);
        assert_eq!(db_mode, 0o600);
    }
}
