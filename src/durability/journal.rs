use rusqlite::{params, Connection, Result as SqlResult};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::pid::Pid;

/// Types of journal entries.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum JournalEntryType {
    ProcessSpawned,
    MessageReceived,
    TurnStarted,
    StatePatched,
    EffectRequested,
    EffectResultRecorded,
    MessageSent,
    TimerScheduled,
    TimerFired,
    ProcessSuspended,
    ProcessResumed,
    ProcessFailed,
    ProcessExited,
    TimerCancelled,
    ChildStarted,
    ChildRestarted,
    Linked,
    Unlinked,
    MonitorCreated,
    MonitorRemoved,
    EffectRetried,
    EffectStateChanged,
    CompensationRecorded,
    CompensationStarted,
    CompensationStepCompleted,
    CompensationFinished,
    EffectShieldBlocked,
}

impl JournalEntryType {
    pub(crate) fn as_str(&self) -> &'static str {
        match self {
            Self::ProcessSpawned => "process_spawned",
            Self::MessageReceived => "message_received",
            Self::TurnStarted => "turn_started",
            Self::StatePatched => "state_patched",
            Self::EffectRequested => "effect_requested",
            Self::EffectResultRecorded => "effect_result_recorded",
            Self::MessageSent => "message_sent",
            Self::TimerScheduled => "timer_scheduled",
            Self::TimerFired => "timer_fired",
            Self::ProcessSuspended => "process_suspended",
            Self::ProcessResumed => "process_resumed",
            Self::ProcessFailed => "process_failed",
            Self::ProcessExited => "process_exited",
            Self::TimerCancelled => "timer_cancelled",
            Self::ChildStarted => "child_started",
            Self::ChildRestarted => "child_restarted",
            Self::Linked => "linked",
            Self::Unlinked => "unlinked",
            Self::MonitorCreated => "monitor_created",
            Self::MonitorRemoved => "monitor_removed",
            Self::EffectRetried => "effect_retried",
            Self::EffectStateChanged => "effect_state_changed",
            Self::CompensationRecorded => "compensation_recorded",
            Self::CompensationStarted => "compensation_started",
            Self::CompensationStepCompleted => "compensation_step_completed",
            Self::CompensationFinished => "compensation_finished",
            Self::EffectShieldBlocked => "effect_shield_blocked",
        }
    }

    pub(crate) fn from_str(s: &str) -> Option<Self> {
        match s {
            "process_spawned" => Some(Self::ProcessSpawned),
            "message_received" => Some(Self::MessageReceived),
            "turn_started" => Some(Self::TurnStarted),
            "state_patched" => Some(Self::StatePatched),
            "effect_requested" => Some(Self::EffectRequested),
            "effect_result_recorded" => Some(Self::EffectResultRecorded),
            "message_sent" => Some(Self::MessageSent),
            "timer_scheduled" => Some(Self::TimerScheduled),
            "timer_fired" => Some(Self::TimerFired),
            "process_suspended" => Some(Self::ProcessSuspended),
            "process_resumed" => Some(Self::ProcessResumed),
            "process_failed" => Some(Self::ProcessFailed),
            "process_exited" => Some(Self::ProcessExited),
            "timer_cancelled" => Some(Self::TimerCancelled),
            "child_started" => Some(Self::ChildStarted),
            "child_restarted" => Some(Self::ChildRestarted),
            "linked" => Some(Self::Linked),
            "unlinked" => Some(Self::Unlinked),
            "monitor_created" => Some(Self::MonitorCreated),
            "monitor_removed" => Some(Self::MonitorRemoved),
            "effect_retried" => Some(Self::EffectRetried),
            "effect_state_changed" => Some(Self::EffectStateChanged),
            "compensation_recorded" => Some(Self::CompensationRecorded),
            "compensation_started" => Some(Self::CompensationStarted),
            "compensation_step_completed" => Some(Self::CompensationStepCompleted),
            "compensation_finished" => Some(Self::CompensationFinished),
            "effect_shield_blocked" => Some(Self::EffectShieldBlocked),
            _ => None,
        }
    }
}

/// A single journal entry.
#[derive(Debug, Clone)]
pub struct JournalEntry {
    pub id: Option<i64>,
    pub pid: Pid,
    pub entry_type: JournalEntryType,
    pub payload: Option<Vec<u8>>,
}

impl JournalEntry {
    pub fn new(pid: Pid, entry_type: JournalEntryType, payload: Option<Vec<u8>>) -> Self {
        Self {
            id: None,
            pid,
            entry_type,
            payload,
        }
    }
}

/// Zero-hash sentinel (32 zero bytes) used when hash chaining is disabled.
const ZERO_HASH: [u8; 32] = [0u8; 32];

/// Compute a SHA-256 hash for a journal entry, chaining from the previous hash.
///
/// This is the core of the hash chain: each entry's hash covers its predecessor,
/// the entry's pid, type, timestamp, and payload. Any tamper breaks the chain.
pub fn compute_hash(prev_hash: Option<&[u8]>, entry: &JournalEntry, created_at: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(prev_hash.unwrap_or(&ZERO_HASH));
    hasher.update(&entry.pid.raw().to_le_bytes());
    hasher.update(entry.entry_type.as_str().as_bytes());
    hasher.update(created_at.as_bytes());
    if let Some(ref payload) = entry.payload {
        hasher.update(payload);
    }
    hasher.finalize().into()
}

/// Report from hash chain verification.
#[derive(Debug, Clone)]
pub struct VerifyReport {
    pub entries_checked: u64,
    pub chain_intact: bool,
}

/// SQLite-backed append-only journal for durable turn events.
pub struct Journal {
    conn: Connection,
    hash_chain_enabled: bool,
}

impl Journal {
    /// Create a new journal. Uses `:memory:` for testing.
    /// Hash chaining is disabled by default for in-memory journals.
    pub fn open_in_memory() -> SqlResult<Self> {
        let conn = Connection::open_in_memory()?;
        let journal = Self {
            conn,
            hash_chain_enabled: false,
        };
        journal.init_schema()?;
        Ok(journal)
    }

    /// Create an in-memory journal with hash chaining enabled.
    /// Used for testing hash chain functionality.
    pub fn open_in_memory_with_hash_chain() -> SqlResult<Self> {
        let conn = Connection::open_in_memory()?;
        let journal = Self {
            conn,
            hash_chain_enabled: true,
        };
        journal.init_schema()?;
        Ok(journal)
    }

    /// Create a journal backed by a file. Hash chaining is enabled.
    pub fn open(path: &str) -> SqlResult<Self> {
        let conn = Connection::open(path)?;
        let journal = Self {
            conn,
            hash_chain_enabled: true,
        };
        journal.init_schema()?;
        Ok(journal)
    }

    /// Initialise the journal schema on an existing connection.
    /// Used for shared-connection atomic commit.
    pub fn from_connection(conn: &Connection) -> SqlResult<()> {
        conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS journal (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          pid INTEGER NOT NULL,
          entry_type TEXT NOT NULL,
          payload BLOB,
          created_at TEXT NOT NULL \
            DEFAULT (datetime('now')),
          prev_hash BLOB,
          entry_hash BLOB NOT NULL DEFAULT X'0000000000000000000000000000000000000000000000000000000000000000',
          hash_version INTEGER NOT NULL DEFAULT 1
      );
      CREATE INDEX IF NOT EXISTS idx_journal_pid
        ON journal(pid);",
        )?;
        Ok(())
    }

    fn init_schema(&self) -> SqlResult<()> {
        self.conn.execute_batch(
            "CREATE TABLE IF NOT EXISTS journal (
          id INTEGER PRIMARY KEY AUTOINCREMENT,
          pid INTEGER NOT NULL,
          entry_type TEXT NOT NULL,
          payload BLOB,
          created_at TEXT NOT NULL DEFAULT (datetime('now')),
          prev_hash BLOB,
          entry_hash BLOB NOT NULL DEFAULT X'0000000000000000000000000000000000000000000000000000000000000000',
          hash_version INTEGER NOT NULL DEFAULT 1
      );
      CREATE INDEX IF NOT EXISTS idx_journal_pid
        ON journal(pid);",
        )?;
        Ok(())
    }

    /// Returns whether hash chaining is enabled for this journal.
    pub fn hash_chain_enabled(&self) -> bool {
        self.hash_chain_enabled
    }

    /// Fetch the last `entry_hash` from the journal (globally, for chain continuity).
    fn last_entry_hash(&self) -> SqlResult<Option<Vec<u8>>> {
        let result: Option<Vec<u8>> = self.conn.query_row(
            "SELECT entry_hash FROM journal ORDER BY id DESC LIMIT 1",
            [],
            |row| row.get(0),
        ).ok();
        Ok(result)
    }

    /// Append a single journal entry.
    pub fn append(&self, entry: &JournalEntry) -> SqlResult<i64> {
        if self.hash_chain_enabled {
            let prev_hash = self.last_entry_hash()?;
            // We need to get the created_at timestamp before inserting so we can compute
            // the hash deterministically. Use SQLite's datetime('now') via a query.
            let created_at: String = self.conn.query_row(
                "SELECT datetime('now')",
                [],
                |row| row.get(0),
            )?;
            let hash = compute_hash(prev_hash.as_deref(), entry, &created_at);
            self.conn.execute(
                "INSERT INTO journal (pid, entry_type, payload, created_at, prev_hash, entry_hash, hash_version) \
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1)",
                params![
                    entry.pid.raw() as i64,
                    entry.entry_type.as_str(),
                    entry.payload,
                    created_at,
                    prev_hash,
                    hash.as_slice(),
                ],
            )?;
        } else {
            self.conn.execute(
                "INSERT INTO journal (pid, entry_type, payload) \
                 VALUES (?1, ?2, ?3)",
                params![
                    entry.pid.raw() as i64,
                    entry.entry_type.as_str(),
                    entry.payload,
                ],
            )?;
        }
        Ok(self.conn.last_insert_rowid())
    }

    /// Append a batch of entries atomically (single transaction).
    pub fn append_batch(&self, entries: &[JournalEntry]) -> SqlResult<Vec<i64>> {
        let tx = self.conn.unchecked_transaction()?;
        let mut ids = Vec::with_capacity(entries.len());

        if self.hash_chain_enabled {
            // Fetch the last hash before the batch starts
            let mut prev_hash: Option<Vec<u8>> = tx.query_row(
                "SELECT entry_hash FROM journal ORDER BY id DESC LIMIT 1",
                [],
                |row| row.get(0),
            ).ok();

            for entry in entries {
                let created_at: String = tx.query_row(
                    "SELECT datetime('now')",
                    [],
                    |row| row.get(0),
                )?;
                let hash = compute_hash(prev_hash.as_deref(), entry, &created_at);
                tx.execute(
                    "INSERT INTO journal (pid, entry_type, payload, created_at, prev_hash, entry_hash, hash_version) \
                     VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1)",
                    params![
                        entry.pid.raw() as i64,
                        entry.entry_type.as_str(),
                        entry.payload,
                        created_at,
                        prev_hash,
                        hash.as_slice(),
                    ],
                )?;
                ids.push(tx.last_insert_rowid());
                prev_hash = Some(hash.to_vec());
            }
        } else {
            for entry in entries {
                tx.execute(
                    "INSERT INTO journal (pid, entry_type, payload) \
                     VALUES (?1, ?2, ?3)",
                    params![
                        entry.pid.raw() as i64,
                        entry.entry_type.as_str(),
                        entry.payload,
                    ],
                )?;
                ids.push(tx.last_insert_rowid());
            }
        }

        tx.commit()?;
        Ok(ids)
    }

    /// Replay journal entries for a process since a given offset (id).
    pub fn replay(&self, pid: Pid, since_id: i64) -> SqlResult<Vec<JournalEntry>> {
        let mut stmt = self.conn.prepare(
            "SELECT id, pid, entry_type, payload FROM journal \
       WHERE pid = ?1 AND id > ?2 ORDER BY id",
        )?;
        let entries = stmt
            .query_map(params![pid.raw() as i64, since_id], |row| {
                let id: i64 = row.get(0)?;
                let pid_raw: i64 = row.get(1)?;
                let entry_type_str: String = row.get(2)?;
                let payload: Option<Vec<u8>> = row.get(3)?;
                Ok(JournalEntry {
                    id: Some(id),
                    pid: Pid::from_raw(pid_raw as u64),
                    entry_type: JournalEntryType::from_str(&entry_type_str)
                        .unwrap_or(JournalEntryType::TurnStarted),
                    payload,
                })
            })?
            .collect::<SqlResult<Vec<_>>>()?;
        Ok(entries)
    }

    /// Count entries for a process.
    pub fn count(&self, pid: Pid) -> SqlResult<i64> {
        self.conn.query_row(
            "SELECT COUNT(*) FROM journal WHERE pid = ?1",
            params![pid.raw() as i64],
            |row| row.get(0),
        )
    }

    /// Truncate entries before a given id (for compaction after snapshot).
    ///
    /// When hash chaining is enabled, truncation is a no-op to preserve chain integrity.
    /// Returns `Ok(0)` in that case.
    pub fn truncate_before(&self, pid: Pid, before_id: i64) -> SqlResult<usize> {
        if self.hash_chain_enabled {
            return Ok(0);
        }
        self.conn.execute(
            "DELETE FROM journal WHERE pid = ?1 AND id < ?2",
            params![pid.raw() as i64, before_id],
        )
    }

    /// Migrate an existing database to the hash chain schema.
    ///
    /// Detects missing columns via PRAGMA table_info, adds them via ALTER TABLE,
    /// then backfills hashes for all existing rows in order.
    pub fn migrate_to_hash_chain(&self) -> SqlResult<()> {
        // Check if entry_hash column exists
        let has_entry_hash = {
            let mut stmt = self.conn.prepare("PRAGMA table_info(journal)")?;
            let columns: Vec<String> = stmt
                .query_map([], |row| {
                    let name: String = row.get(1)?;
                    Ok(name)
                })?
                .collect::<SqlResult<Vec<_>>>()?;
            columns.contains(&"entry_hash".to_string())
        };

        if has_entry_hash {
            // Already migrated
            return Ok(());
        }

        // Add the three new columns
        self.conn.execute_batch(
            "ALTER TABLE journal ADD COLUMN prev_hash BLOB;
             ALTER TABLE journal ADD COLUMN entry_hash BLOB NOT NULL DEFAULT X'0000000000000000000000000000000000000000000000000000000000000000';
             ALTER TABLE journal ADD COLUMN hash_version INTEGER NOT NULL DEFAULT 1;",
        )?;

        // Backfill hashes for all existing rows in order
        let mut read_stmt = self.conn.prepare(
            "SELECT id, pid, entry_type, payload, created_at FROM journal ORDER BY id",
        )?;
        let rows: Vec<(i64, i64, String, Option<Vec<u8>>, String)> = read_stmt
            .query_map([], |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            })?
            .collect::<SqlResult<Vec<_>>>()?;

        let mut prev_hash: Option<Vec<u8>> = None;

        for (id, pid_raw, entry_type_str, payload, created_at) in &rows {
            let entry = JournalEntry {
                id: Some(*id),
                pid: Pid::from_raw(*pid_raw as u64),
                entry_type: JournalEntryType::from_str(entry_type_str)
                    .unwrap_or(JournalEntryType::TurnStarted),
                payload: payload.clone(),
            };
            let hash = compute_hash(prev_hash.as_deref(), &entry, created_at);
            self.conn.execute(
                "UPDATE journal SET prev_hash = ?1, entry_hash = ?2, hash_version = 1 WHERE id = ?3",
                params![prev_hash, hash.as_slice(), id],
            )?;
            prev_hash = Some(hash.to_vec());
        }

        Ok(())
    }

    /// Walk the full global hash chain and return a verification report.
    ///
    /// Returns `Err(String)` with a description if any link is broken.
    pub fn verify(&self) -> Result<VerifyReport, String> {
        self.verify_internal(None)
    }

    /// Walk the full global hash chain but only count entries belonging to the given pid.
    ///
    /// The entire chain is still validated; only the `entries_checked` counter is filtered.
    pub fn verify_pid(&self, pid: Pid) -> Result<VerifyReport, String> {
        self.verify_internal(Some(pid))
    }

    fn verify_internal(&self, filter_pid: Option<Pid>) -> Result<VerifyReport, String> {
        let mut stmt = self
            .conn
            .prepare(
                "SELECT id, pid, entry_type, payload, created_at, prev_hash, entry_hash \
                 FROM journal ORDER BY id",
            )
            .map_err(|e| format!("prepare: {e}"))?;

        let mut rows = stmt.query([]).map_err(|e| format!("query: {e}"))?;
        let mut prev_hash: Option<Vec<u8>> = None;
        let mut checked = 0u64;

        while let Some(row) = rows.next().map_err(|e| format!("next: {e}"))? {
            let id: i64 = row.get(0).map_err(|e| format!("get id: {e}"))?;
            let pid_raw: i64 = row.get(1).map_err(|e| format!("get pid: {e}"))?;
            let entry_type_str: String = row.get(2).map_err(|e| format!("get type: {e}"))?;
            let payload: Option<Vec<u8>> = row.get(3).map_err(|e| format!("get payload: {e}"))?;
            let created_at: String =
                row.get(4).map_err(|e| format!("get created_at: {e}"))?;
            let stored_hash: Vec<u8> = row.get(6).map_err(|e| format!("get hash: {e}"))?;

            // Skip zero-hash entries (written without hash chaining)
            if stored_hash.iter().all(|&b| b == 0) {
                continue;
            }

            let entry = JournalEntry {
                id: Some(id),
                pid: Pid::from_raw(pid_raw as u64),
                entry_type: JournalEntryType::from_str(&entry_type_str)
                    .unwrap_or(JournalEntryType::TurnStarted),
                payload,
            };

            let expected = compute_hash(prev_hash.as_deref(), &entry, &created_at);
            if expected.as_slice() != stored_hash.as_slice() {
                return Err(format!(
                    "chain broken at entry {}: expected {:02x}{:02x}{:02x}{:02x}..., \
                     got {:02x}{:02x}{:02x}{:02x}...",
                    id,
                    expected[0],
                    expected[1],
                    expected[2],
                    expected[3],
                    stored_hash[0],
                    stored_hash[1],
                    stored_hash[2],
                    stored_hash[3]
                ));
            }

            if filter_pid.is_none() || filter_pid == Some(entry.pid) {
                checked += 1;
            }
            prev_hash = Some(stored_hash);
        }

        Ok(VerifyReport {
            entries_checked: checked,
            chain_intact: true,
        })
    }

    /// Test helper: access the underlying connection for verification queries.
    #[cfg(test)]
    pub fn conn(&self) -> &Connection {
        &self.conn
    }
}

/// Verify the hash chain on an arbitrary connection (e.g. the shared connection
/// used by TurnExecutor for atomic commits).
///
/// Walks the full `journal` table in id order, recomputes each hash, and checks
/// it against the stored `entry_hash`. Entries with zero-hash are skipped (written
/// before hash chaining was enabled).
pub fn verify_on_connection(conn: &Connection) -> Result<VerifyReport, String> {
    let mut stmt = conn
        .prepare(
            "SELECT id, pid, entry_type, payload, created_at, prev_hash, entry_hash \
             FROM journal ORDER BY id",
        )
        .map_err(|e| format!("prepare: {e}"))?;

    let mut rows = stmt.query([]).map_err(|e| format!("query: {e}"))?;
    let mut prev_hash: Option<Vec<u8>> = None;
    let mut checked = 0u64;

    while let Some(row) = rows.next().map_err(|e| format!("next: {e}"))? {
        let id: i64 = row.get(0).map_err(|e| format!("get id: {e}"))?;
        let pid_raw: i64 = row.get(1).map_err(|e| format!("get pid: {e}"))?;
        let entry_type_str: String = row.get(2).map_err(|e| format!("get type: {e}"))?;
        let payload: Option<Vec<u8>> = row.get(3).map_err(|e| format!("get payload: {e}"))?;
        let created_at: String =
            row.get(4).map_err(|e| format!("get created_at: {e}"))?;
        let stored_hash: Vec<u8> = row.get(6).map_err(|e| format!("get hash: {e}"))?;

        // Skip zero-hash entries (written without hash chaining)
        if stored_hash.iter().all(|&b| b == 0) {
            continue;
        }

        let entry = JournalEntry {
            id: Some(id),
            pid: Pid::from_raw(pid_raw as u64),
            entry_type: JournalEntryType::from_str(&entry_type_str)
                .unwrap_or(JournalEntryType::TurnStarted),
            payload,
        };

        let expected = compute_hash(prev_hash.as_deref(), &entry, &created_at);
        if expected.as_slice() != stored_hash.as_slice() {
            return Err(format!(
                "chain broken at entry {}: expected {:02x}{:02x}{:02x}{:02x}..., \
                 got {:02x}{:02x}{:02x}{:02x}...",
                id,
                expected[0],
                expected[1],
                expected[2],
                expected[3],
                stored_hash[0],
                stored_hash[1],
                stored_hash[2],
                stored_hash[3]
            ));
        }

        checked += 1;
        prev_hash = Some(stored_hash);
    }

    Ok(VerifyReport {
        entries_checked: checked,
        chain_intact: true,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pid::Pid;

    #[test]
    fn test_journal_append_and_replay() {
        let journal = Journal::open_in_memory().unwrap();
        let pid = Pid::from_raw(1);

        let entry = JournalEntry::new(pid, JournalEntryType::ProcessSpawned, None);
        let id = journal.append(&entry).unwrap();
        assert!(id > 0);

        let entries = journal.replay(pid, 0).unwrap();
        assert_eq!(entries.len(), 1);
        assert!(matches!(
            entries[0].entry_type,
            JournalEntryType::ProcessSpawned
        ));
    }

    #[test]
    fn test_journal_append_batch() {
        let journal = Journal::open_in_memory().unwrap();
        let pid = Pid::from_raw(1);

        let entries = vec![
            JournalEntry::new(pid, JournalEntryType::TurnStarted, None),
            JournalEntry::new(
                pid,
                JournalEntryType::EffectRequested,
                Some(b"llm-call".to_vec()),
            ),
            JournalEntry::new(
                pid,
                JournalEntryType::StatePatched,
                Some(b"state-v1".to_vec()),
            ),
        ];

        let ids = journal.append_batch(&entries).unwrap();
        assert_eq!(ids.len(), 3);

        let replayed = journal.replay(pid, 0).unwrap();
        assert_eq!(replayed.len(), 3);
    }

    #[test]
    fn test_journal_replay_since() {
        let journal = Journal::open_in_memory().unwrap();
        let pid = Pid::from_raw(1);

        let e1 = JournalEntry::new(pid, JournalEntryType::ProcessSpawned, None);
        let id1 = journal.append(&e1).unwrap();

        let e2 = JournalEntry::new(pid, JournalEntryType::TurnStarted, None);
        let _id2 = journal.append(&e2).unwrap();

        let e3 = JournalEntry::new(pid, JournalEntryType::MessageReceived, None);
        let _id3 = journal.append(&e3).unwrap();

        // Replay since id1 -- should get entries 2 and 3
        let entries = journal.replay(pid, id1).unwrap();
        assert_eq!(entries.len(), 2);
    }

    #[test]
    fn test_journal_count() {
        let journal = Journal::open_in_memory().unwrap();
        let pid = Pid::from_raw(1);

        assert_eq!(journal.count(pid).unwrap(), 0);

        journal
            .append(&JournalEntry::new(
                pid,
                JournalEntryType::ProcessSpawned,
                None,
            ))
            .unwrap();
        journal
            .append(&JournalEntry::new(pid, JournalEntryType::TurnStarted, None))
            .unwrap();

        assert_eq!(journal.count(pid).unwrap(), 2);
    }

    #[test]
    fn test_journal_truncate() {
        let journal = Journal::open_in_memory().unwrap();
        let pid = Pid::from_raw(1);

        let ids: Vec<i64> = (0..5)
            .map(|_| {
                journal
                    .append(&JournalEntry::new(pid, JournalEntryType::TurnStarted, None))
                    .unwrap()
            })
            .collect();

        // Truncate entries before ids[3]
        let deleted = journal.truncate_before(pid, ids[3]).unwrap();
        assert_eq!(deleted, 3);

        let remaining = journal.replay(pid, 0).unwrap();
        assert_eq!(remaining.len(), 2);
    }

    #[test]
    fn test_journal_isolates_pids() {
        let journal = Journal::open_in_memory().unwrap();
        let pid1 = Pid::from_raw(1);
        let pid2 = Pid::from_raw(2);

        journal
            .append(&JournalEntry::new(
                pid1,
                JournalEntryType::ProcessSpawned,
                None,
            ))
            .unwrap();
        journal
            .append(&JournalEntry::new(
                pid2,
                JournalEntryType::ProcessSpawned,
                None,
            ))
            .unwrap();
        journal
            .append(&JournalEntry::new(
                pid1,
                JournalEntryType::TurnStarted,
                None,
            ))
            .unwrap();

        assert_eq!(journal.count(pid1).unwrap(), 2);
        assert_eq!(journal.count(pid2).unwrap(), 1);

        let entries = journal.replay(pid1, 0).unwrap();
        assert_eq!(entries.len(), 2);
    }

    #[test]
    fn test_journal_payload_roundtrip() {
        let journal = Journal::open_in_memory().unwrap();
        let pid = Pid::from_raw(1);
        let payload = serde_json::to_vec(&serde_json::json!({
          "effect": "llm",
          "tokens": 100
        }))
        .unwrap();

        journal
            .append(&JournalEntry::new(
                pid,
                JournalEntryType::EffectRequested,
                Some(payload.clone()),
            ))
            .unwrap();

        let entries = journal.replay(pid, 0).unwrap();
        assert_eq!(entries[0].payload.as_ref().unwrap(), &payload);
    }

    #[test]
    fn test_journal_entry_type_effect_state_changed() {
        let t = JournalEntryType::EffectStateChanged;
        assert_eq!(t.as_str(), "effect_state_changed");
        assert_eq!(
            JournalEntryType::from_str("effect_state_changed"),
            Some(JournalEntryType::EffectStateChanged)
        );
    }

    // ---- Hash chain tests ----

    #[test]
    fn test_compute_hash_deterministic() {
        let entry = JournalEntry::new(Pid::from_raw(1), JournalEntryType::TurnStarted, None);
        let h1 = compute_hash(None, &entry, "2026-03-24T12:00:00");
        let h2 = compute_hash(None, &entry, "2026-03-24T12:00:00");
        assert_eq!(h1, h2);
    }

    #[test]
    fn test_compute_hash_chains() {
        let e1 = JournalEntry::new(Pid::from_raw(1), JournalEntryType::TurnStarted, None);
        let h1 = compute_hash(None, &e1, "2026-03-24T12:00:00");
        let e2 = JournalEntry::new(Pid::from_raw(1), JournalEntryType::MessageSent, None);
        let h2 = compute_hash(Some(&h1), &e2, "2026-03-24T12:00:01");
        assert_ne!(h1, h2);
        // Different prev_hash produces different output
        let h2_alt = compute_hash(None, &e2, "2026-03-24T12:00:01");
        assert_ne!(h2, h2_alt);
    }

    #[test]
    fn test_hash_chain_append_produces_hashes() {
        let journal = Journal::open_in_memory_with_hash_chain().unwrap();
        let pid = Pid::from_raw(1);
        journal
            .append(&JournalEntry::new(
                pid,
                JournalEntryType::TurnStarted,
                None,
            ))
            .unwrap();
        journal
            .append(&JournalEntry::new(
                pid,
                JournalEntryType::MessageSent,
                None,
            ))
            .unwrap();

        // Verify hashes are non-zero and chained
        let mut stmt = journal
            .conn()
            .prepare("SELECT entry_hash, prev_hash FROM journal ORDER BY id")
            .unwrap();
        let rows: Vec<(Vec<u8>, Option<Vec<u8>>)> = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<SqlResult<Vec<_>>>()
            .unwrap();

        assert_eq!(rows.len(), 2);
        // First hash is non-zero
        assert!(!rows[0].0.iter().all(|&b| b == 0));
        // First prev_hash is NULL
        assert!(rows[0].1.is_none());
        // Second prev_hash equals first entry_hash
        assert_eq!(rows[1].1.as_ref().unwrap(), &rows[0].0);
    }

    #[test]
    fn test_truncate_noop_when_hash_chain_active() {
        let journal = Journal::open_in_memory_with_hash_chain().unwrap();
        let pid = Pid::from_raw(1);
        for _ in 0..5 {
            journal
                .append(&JournalEntry::new(
                    pid,
                    JournalEntryType::TurnStarted,
                    None,
                ))
                .unwrap();
        }
        let deleted = journal.truncate_before(pid, 3).unwrap();
        assert_eq!(deleted, 0); // no-op
        assert_eq!(journal.count(pid).unwrap(), 5); // all entries still there
    }

    #[test]
    fn test_hash_chain_append_batch_produces_chained_hashes() {
        let journal = Journal::open_in_memory_with_hash_chain().unwrap();
        let pid = Pid::from_raw(1);

        let entries = vec![
            JournalEntry::new(pid, JournalEntryType::TurnStarted, None),
            JournalEntry::new(
                pid,
                JournalEntryType::EffectRequested,
                Some(b"llm-call".to_vec()),
            ),
            JournalEntry::new(pid, JournalEntryType::MessageSent, None),
        ];

        let ids = journal.append_batch(&entries).unwrap();
        assert_eq!(ids.len(), 3);

        let mut stmt = journal
            .conn()
            .prepare("SELECT entry_hash, prev_hash FROM journal ORDER BY id")
            .unwrap();
        let rows: Vec<(Vec<u8>, Option<Vec<u8>>)> = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<SqlResult<Vec<_>>>()
            .unwrap();

        assert_eq!(rows.len(), 3);
        // First entry: non-zero hash, NULL prev_hash
        assert!(!rows[0].0.iter().all(|&b| b == 0));
        assert!(rows[0].1.is_none());
        // Each subsequent entry chains from the previous
        assert_eq!(rows[1].1.as_ref().unwrap(), &rows[0].0);
        assert_eq!(rows[2].1.as_ref().unwrap(), &rows[1].0);
    }

    #[test]
    fn test_no_hash_chain_produces_zero_hashes() {
        let journal = Journal::open_in_memory().unwrap();
        let pid = Pid::from_raw(1);
        journal
            .append(&JournalEntry::new(
                pid,
                JournalEntryType::TurnStarted,
                None,
            ))
            .unwrap();

        let mut stmt = journal
            .conn()
            .prepare("SELECT entry_hash, prev_hash FROM journal ORDER BY id")
            .unwrap();
        let rows: Vec<(Vec<u8>, Option<Vec<u8>>)> = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?)))
            .unwrap()
            .collect::<SqlResult<Vec<_>>>()
            .unwrap();

        assert_eq!(rows.len(), 1);
        // entry_hash is zero sentinel (default)
        assert!(rows[0].0.iter().all(|&b| b == 0));
        // prev_hash is NULL (default)
        assert!(rows[0].1.is_none());
    }

    #[test]
    fn test_migrate_to_hash_chain() {
        // Create a journal with the OLD schema (no hash columns)
        let conn = Connection::open_in_memory().unwrap();
        conn.execute_batch(
            "CREATE TABLE journal (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                pid INTEGER NOT NULL,
                entry_type TEXT NOT NULL,
                payload BLOB,
                created_at TEXT NOT NULL DEFAULT (datetime('now'))
            );
            CREATE INDEX IF NOT EXISTS idx_journal_pid ON journal(pid);",
        )
        .unwrap();

        // Insert some rows the old way
        conn.execute(
            "INSERT INTO journal (pid, entry_type, payload) VALUES (1, 'turn_started', NULL)",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO journal (pid, entry_type, payload) VALUES (1, 'message_sent', X'deadbeef')",
            [],
        )
        .unwrap();

        let journal = Journal {
            conn,
            hash_chain_enabled: true,
        };

        // Migrate
        journal.migrate_to_hash_chain().unwrap();

        // Verify columns exist and hashes are backfilled
        let mut stmt = journal
            .conn()
            .prepare("SELECT entry_hash, prev_hash, hash_version FROM journal ORDER BY id")
            .unwrap();
        let rows: Vec<(Vec<u8>, Option<Vec<u8>>, i64)> = stmt
            .query_map([], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
            .unwrap()
            .collect::<SqlResult<Vec<_>>>()
            .unwrap();

        assert_eq!(rows.len(), 2);
        // First entry hash is non-zero (backfilled)
        assert!(!rows[0].0.iter().all(|&b| b == 0));
        // First prev_hash is NULL (genesis)
        assert!(rows[0].1.is_none());
        // Second prev_hash equals first entry_hash
        assert_eq!(rows[1].1.as_ref().unwrap(), &rows[0].0);
        // hash_version is 1
        assert_eq!(rows[0].2, 1);
        assert_eq!(rows[1].2, 1);
    }

    #[test]
    fn test_migrate_idempotent() {
        let journal = Journal::open_in_memory_with_hash_chain().unwrap();
        // Already has hash columns from init_schema
        // Migration should be a no-op
        journal.migrate_to_hash_chain().unwrap();
        // Should still work fine
        let pid = Pid::from_raw(1);
        journal
            .append(&JournalEntry::new(
                pid,
                JournalEntryType::TurnStarted,
                None,
            ))
            .unwrap();
        assert_eq!(journal.count(pid).unwrap(), 1);
    }

    #[test]
    fn test_compute_hash_with_payload() {
        let entry_no_payload =
            JournalEntry::new(Pid::from_raw(1), JournalEntryType::TurnStarted, None);
        let entry_with_payload = JournalEntry::new(
            Pid::from_raw(1),
            JournalEntryType::TurnStarted,
            Some(b"some data".to_vec()),
        );
        let h1 = compute_hash(None, &entry_no_payload, "2026-03-24T12:00:00");
        let h2 = compute_hash(None, &entry_with_payload, "2026-03-24T12:00:00");
        // Different payload produces different hash
        assert_ne!(h1, h2);
    }

    #[test]
    fn test_hash_chain_enabled_flag() {
        let mem = Journal::open_in_memory().unwrap();
        assert!(!mem.hash_chain_enabled());

        let hc = Journal::open_in_memory_with_hash_chain().unwrap();
        assert!(hc.hash_chain_enabled());
    }

    // ---- Verify / verify_pid tests ----

    #[test]
    fn test_verify_clean_chain() {
        let journal = Journal::open_in_memory_with_hash_chain().unwrap();
        let pid = Pid::from_raw(1);
        journal
            .append(&JournalEntry::new(
                pid,
                JournalEntryType::TurnStarted,
                None,
            ))
            .unwrap();
        journal
            .append(&JournalEntry::new(
                pid,
                JournalEntryType::MessageSent,
                None,
            ))
            .unwrap();
        let report = journal.verify().unwrap();
        assert!(report.chain_intact);
        assert_eq!(report.entries_checked, 2);
    }

    #[test]
    fn test_verify_detects_tampered_payload() {
        let journal = Journal::open_in_memory_with_hash_chain().unwrap();
        let pid = Pid::from_raw(1);
        journal
            .append(&JournalEntry::new(
                pid,
                JournalEntryType::TurnStarted,
                Some(b"original".to_vec()),
            ))
            .unwrap();

        // Tamper: directly modify the payload
        journal
            .conn()
            .execute(
                "UPDATE journal SET payload = ?1 WHERE id = 1",
                rusqlite::params![b"tampered".to_vec()],
            )
            .unwrap();

        let result = journal.verify();
        assert!(result.is_err());
        assert!(result.unwrap_err().contains("chain broken at entry 1"));
    }

    #[test]
    fn test_verify_detects_deleted_entry() {
        let journal = Journal::open_in_memory_with_hash_chain().unwrap();
        let pid = Pid::from_raw(1);
        for _ in 0..3 {
            journal
                .append(&JournalEntry::new(
                    pid,
                    JournalEntryType::TurnStarted,
                    None,
                ))
                .unwrap();
        }

        // Delete middle entry
        journal
            .conn()
            .execute("DELETE FROM journal WHERE id = 2", [])
            .unwrap();

        let result = journal.verify();
        assert!(result.is_err()); // chain broken because entry 3's prev_hash points to entry 2
    }

    #[test]
    fn test_verify_pid_walks_full_chain_filters_report() {
        let journal = Journal::open_in_memory_with_hash_chain().unwrap();
        let pid1 = Pid::from_raw(1);
        let pid2 = Pid::from_raw(2);

        journal
            .append(&JournalEntry::new(
                pid1,
                JournalEntryType::TurnStarted,
                None,
            ))
            .unwrap();
        journal
            .append(&JournalEntry::new(
                pid2,
                JournalEntryType::TurnStarted,
                None,
            ))
            .unwrap();
        journal
            .append(&JournalEntry::new(
                pid1,
                JournalEntryType::MessageSent,
                None,
            ))
            .unwrap();

        let report = journal.verify_pid(pid1).unwrap();
        assert!(report.chain_intact);
        assert_eq!(report.entries_checked, 2); // only pid1 entries counted

        let report2 = journal.verify_pid(pid2).unwrap();
        assert_eq!(report2.entries_checked, 1); // only pid2 entry counted
    }

    #[test]
    fn test_verify_empty_journal() {
        let journal = Journal::open_in_memory_with_hash_chain().unwrap();
        let report = journal.verify().unwrap();
        assert!(report.chain_intact);
        assert_eq!(report.entries_checked, 0);
    }
}
