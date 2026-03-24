# ZeptoShield + Hash-Chained Journal Design

**Date:** 2026-03-24
**Status:** Approved
**Scope:** New `zeptoshield` crate + hash-chained journal enhancement in zeptort

## Motivation

ZeptoStack (zeptort + zeptocapsule + zeptopm) covers 4 of 5 AVM pillars (security approvals, resource budgeting, sandbox isolation, audit metrics). Two gaps remain:

1. **Content-level inspection** — effects pass raw JSON payloads with no scanning for injection attacks, PII leakage, or credential exposure
2. **Tamper-proof audit log** — journal is append-only SQLite but has no cryptographic integrity verification

This design closes both gaps.

## Part 1: zeptoshield Crate

### Purpose

Pure scanning library for content inspection. No runtime, no IO, no async. Takes bytes in, returns scan results out. Used by both zeptort (reactor) and zeptopm (worker) at their dispatch chokepoints.

### Location

`~/ios/zeptoshield/` — standalone crate, same level as zeptort/zeptocapsule/zeptopm.

### Public API

```rust
/// Main entry point — stateless, no IO
pub fn scan(payload: &[u8], config: &ShieldConfig) -> ScanResult;

pub struct ShieldConfig {
    /// User-defined rules that extend or override defaults
    pub rules: Vec<ScanRule>,
    /// Whether to load built-in default patterns (default: true)
    pub use_defaults: bool,
}

pub struct ScanRule {
    pub name: String,
    pub category: Category,
    pub pattern: String,        // regex pattern (compiled at config load)
    pub action: Action,
    pub severity: Severity,
}

pub enum Action {
    /// Reject the effect entirely
    Block,
    /// Replace matched content with [REDACTED] and allow
    Redact,
    /// Log finding but allow through
    Warn,
}

pub enum Category {
    Injection,
    Pii,
    Credential,
    Custom(String),
}

pub enum Severity {
    Critical,
    High,
    Medium,
    Low,
}

pub struct ScanResult {
    pub decision: Decision,
    pub findings: Vec<Finding>,
}

pub enum Decision {
    /// No issues found, or only Warn-level findings
    Allow,
    /// At least one Block-action rule matched
    Deny(String),
    /// PII/content was redacted; contains sanitized payload
    Redacted(Vec<u8>),
}

pub struct Finding {
    pub rule_name: String,
    pub category: Category,
    pub severity: Severity,
    pub action: Action,
    /// For Credential findings: first 4 + last 4 chars with "****" between.
    /// For all others: the full matched text.
    pub matched_text: String,
    pub byte_offset: usize,
}
```

### Decision Logic

Rules are evaluated in order. The final decision is the most severe action found:

1. If any rule matches with `Action::Block` → `Decision::Deny`
2. Else if any rule matches with `Action::Redact` → `Decision::Redacted(sanitized_payload)`
3. Else if any rule matches with `Action::Warn` → `Decision::Allow` (findings still populated)
4. No matches → `Decision::Allow` (empty findings)

When multiple `Redact` rules match, all are applied to the payload sequentially.

### Built-in Default Patterns (~30 rules)

**Injection (Action::Block, Severity::Critical):**
- SQL injection: `UNION\s+SELECT`, `';\s*DROP`, `OR\s+1\s*=\s*1`, `UNION\s+ALL\s+SELECT`
- Shell injection: `;\s*rm\s`, `\$\(`, `` ` `` (backtick commands), `\|\s*bash`, `>\s*/dev/`
- Template injection (**Action::Warn**, not Block — LLM prompts legitimately use templates): `\{\{.*\}\}` (Jinja/Handlebars), `\{%.*%\}` (Jinja blocks)

**PII (Action::Redact, Severity::High):**
- Email: `[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}`
- Phone (US): `\b\d{3}[-.]?\d{3}[-.]?\d{4}\b`, (international): `\b\+[1-9]\d{6,14}\b` (requires `+` prefix to avoid false positives on numeric JSON fields)
- SSN: `\d{3}-\d{2}-\d{4}`
- Credit card: `\b(?:\d[ -]*?){13,19}\b` (with Luhn validation in post-match)
- IP address (private): `\b(?:10\.\d+|172\.(?:1[6-9]|2\d|3[01])|192\.168)\.\d+\.\d+\b`

**Credentials (Action::Block, Severity::Critical):**
- AWS access key: `AKIA[0-9A-Z]{16}`
- GitHub token: `gh[ps]_[A-Za-z0-9_]{36,}`
- Generic bearer: `Bearer\s+[A-Za-z0-9\-._~+/]+=*`
- Anthropic key: `sk-ant-[A-Za-z0-9\-]{20,}`
- OpenAI key: `sk-[A-Za-z0-9]{20,}`
- Env file content: `(?:API_KEY|SECRET|PASSWORD|TOKEN)\s*=\s*\S+`
- Private key header: `-----BEGIN (?:RSA |EC )?PRIVATE KEY-----`

### File Layout

```
~/ios/zeptoshield/
├── Cargo.toml
├── CLAUDE.md
├── src/
│   ├── lib.rs          # public API: scan(), re-exports
│   ├── types.rs        # ScanRule, Action, Category, Severity, Finding, Decision
│   ├── defaults.rs     # built-in ~30 patterns organized by category
│   ├── scanner.rs      # scan engine: compile rules, match, decide
│   └── redact.rs       # redaction logic: replace matches, preserve byte offsets
└── tests/
    └── integration.rs  # end-to-end: payload in → result out
```

### Dependencies

```toml
[dependencies]
regex = "1"
serde = { version = "1", features = ["derive"] }
```

No async. No IO. No runtime.

`ShieldConfig` implements `Default` with `use_defaults: true` and empty `rules`.

### Performance

Default patterns are compiled into a `regex::RegexSet` for single-pass matching over the input. Individual `Regex` objects are kept alongside the set for extraction of match positions (needed for redaction and findings). The set determines *which* rules matched; individual regexes are only run for those matches.

## Part 2: Hash-Chained Journal

### Purpose

Add SHA-256 hash chaining to zeptort's existing append-only SQLite journal. This is a **self-consistency check**: any deleted, modified, or reordered entry breaks the chain, and `verify()` detects it.

**Threat model:** Detects accidental corruption, partial writes, and unsophisticated tampering (e.g., editing a single row). Does NOT defend against an attacker with direct SQLite write access who recomputes downstream hashes. For that, a future enhancement would add external anchoring (periodic hash published to an append-only external store) or cryptographic signatures. The "What This Does NOT Cover" section documents this explicitly.

### Schema Change

```sql
CREATE TABLE IF NOT EXISTS journal (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    pid INTEGER NOT NULL,
    entry_type TEXT NOT NULL,
    payload BLOB,
    created_at TEXT NOT NULL DEFAULT (datetime('now')),
    prev_hash BLOB,                          -- SHA-256 of previous entry (NULL for first)
    entry_hash BLOB NOT NULL,                -- SHA-256(prev_hash || pid || entry_type || created_at || payload)
    hash_version INTEGER NOT NULL DEFAULT 1  -- 1 = SHA-256 (for future algorithm upgrades)
);
```

### Hash Computation

```rust
fn compute_hash(prev_hash: Option<&[u8]>, entry: &JournalEntry, created_at: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(prev_hash.unwrap_or(&[0u8; 32]));
    hasher.update(&entry.pid.raw().to_le_bytes());
    hasher.update(entry.entry_type.as_str().as_bytes());
    hasher.update(created_at.as_bytes());
    if let Some(ref payload) = entry.payload {
        hasher.update(payload);
    }
    hasher.finalize().into()
}
```

The chain is **global** (not per-pid) — this prevents entry deletion even across different processes.

### Modified Write Paths

There are **three** write paths into the journal table. All three must compute hashes:

**1. `Journal::append()` / `append_batch()`** (used by legacy commit path):
- `append()`: Fetch last `entry_hash`, compute new hash, insert with `prev_hash` + `entry_hash`
- `append_batch()`: Fetch last `entry_hash` once, chain through the batch

**2. `TurnExecutor::commit_atomic()`** (primary durable write path):
This is the main production path. It writes journal entries via raw SQL on `shared_conn`, bypassing `Journal::append()` entirely. Hash computation must be added directly into this transaction:

```rust
fn commit_atomic(conn, turn, entries, ...) {
    let tx = conn.unchecked_transaction()?;

    // Fetch last hash from the chain
    let mut prev: Option<Vec<u8>> = conn.query_row(
        "SELECT entry_hash FROM journal ORDER BY id DESC LIMIT 1",
        [], |row| row.get(0),
    ).ok();

    let created_at = /* current datetime string */;

    for entry in entries {
        let hash = compute_hash(prev.as_deref(), entry, &created_at);
        tx.execute(
            "INSERT INTO journal (pid, entry_type, payload, created_at, prev_hash, entry_hash, hash_version)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, 1)",
            params![entry.pid, entry.entry_type, entry.payload, created_at, prev, hash],
        )?;
        prev = Some(hash.to_vec());
    }

    // Snapshot write (unchanged) ...
    // Compaction: SKIP when hash chaining is active (see below)

    tx.commit()?;
}
```

**3. `TurnExecutor::commit_legacy()`** (fallback path, uses `Journal::append_batch()`):
This path delegates to `Journal::append_batch()`, which already handles hash chaining (path 1). No additional changes needed here beyond the `append_batch()` modifications.

**Key invariant:** The `compute_hash()` function is defined in `durability/journal.rs` and used by all three paths. It is not duplicated.

### Verification API

```rust
impl Journal {
    /// Walk the full global chain, return report or first broken link.
    pub fn verify(&self) -> Result<VerifyReport, ChainError>;

    /// Walk the full global chain but only report on entries belonging
    /// to the given pid. This verifies the entire chain under the hood
    /// (since the chain is global), then filters findings to the
    /// requested pid. Does NOT attempt to verify a per-pid sub-chain.
    pub fn verify_pid(&self, pid: Pid) -> Result<VerifyReport, ChainError>;
}

pub struct VerifyReport {
    pub entries_checked: u64,
    pub chain_intact: bool,
}

pub struct ChainError {
    pub entry_id: i64,
    pub expected_hash: [u8; 32],
    pub actual_hash: [u8; 32],
}
```

Verification is **on-demand only** — not called during replay. Zero overhead on normal operations and recovery.

### Compaction and Hash Chain Coexistence

Journal compaction currently happens in **three places**:
1. `TurnExecutor::commit_atomic()` — `DELETE FROM journal WHERE pid = ?1 AND id < ?2` (lines 218-223)
2. `TurnExecutor::commit_legacy()` — calls `journal.truncate_before(pid, first_id)` (line 260)
3. `Journal::truncate_before()` — the underlying delete method (line 244)

All three break the global hash chain. Resolution:

**When hash chaining is active, all compaction is skipped.** Specifically:
- `commit_atomic()`: the `DELETE FROM journal` block is gated behind a `hash_chain_enabled` flag on the connection/executor
- `commit_legacy()`: the `truncate_before()` call is similarly gated
- `Journal::truncate_before()`: returns `Ok(0)` without deleting when hash chaining is active

The journal becomes truly append-only. This is acceptable because:
- Snapshots already store compacted state — the journal tail is only needed for replay after the last snapshot
- Replay uses `journal.replay(pid, since_id)` which skips old entries by id anyway — they don't slow down recovery
- Disk growth is bounded: old entries are inert data, and a future `archive()` method can export them to a separate file with a "chain anchor" (the last hash before archival) so verification works across archives

**Storage impact:** For a process doing 10 turns/minute with 3 entries/turn, that's ~30 entries/min × ~200 bytes = ~6KB/min = ~8.6MB/day. Acceptable for audit-grade durability. Long-running deployments should use the archive method.

When hash chaining is disabled (e.g., in-memory test journals, `hash_chain_enabled: false`), compaction continues to work as before — no behavioral change for existing tests.

### Migration

Existing journals without hash columns: add columns via `ALTER TABLE`, then backfill hashes from entry 1 forward in a single transaction. First entry gets `prev_hash = NULL`.

### Hash Algorithm Versioning

The schema includes a version field for future algorithm upgrades:

```sql
    hash_version INTEGER NOT NULL DEFAULT 1  -- 1 = SHA-256
```

### Timestamp in Hash

`created_at` is included in the hash computation to prevent timestamp tampering:

```rust
fn compute_hash(prev_hash: Option<&[u8]>, entry: &JournalEntry, created_at: &str) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(prev_hash.unwrap_or(&[0u8; 32]));
    hasher.update(&entry.pid.raw().to_le_bytes());
    hasher.update(entry.entry_type.as_str().as_bytes());
    hasher.update(created_at.as_bytes());
    if let Some(ref payload) = entry.payload {
        hasher.update(payload);
    }
    hasher.finalize().into()
}
```

### Dependency

`sha2 = "0.10"` is already present in zeptort's `Cargo.toml`.

### Schema Paths

Both `init_schema()` (used by `Journal::open()` / `open_in_memory()`) and `from_connection()` (used by `TurnExecutor` for shared-connection atomic commits) must be updated to include the new columns.

## Part 3: Integration Points

### zeptort: Shield Enforcement Layer

**The actual turn execution flow** (from `runtime.rs:491-569`):

```
1. engine.take_outbound_effects()  → `effects: Vec<(Pid, EffectRequest)>`
2. Clone effects into TurnCommit per pid
3. executor.commit(&turn)          → journals EffectRequested entries
4. engine.send(msg) for messages
5. for (pid, req) in effects       → dispatch_effect_request(pid, req)
```

**Key problem:** Step 2 clones from `effects`, but step 5 iterates the *original* `effects` vec. Shield must modify `effects` (the single source of truth) *before* both journaling and dispatch happen.

**Integration point: between step 1 and step 2, operating on the `effects` vec.**

```rust
// In SchedulerRuntime::tick(), after take_outbound_effects() (line 492),
// before building TurnCommit (line 541):

fn shield_scan_effects(
    &self,
    effects: &mut Vec<(Pid, EffectRequest)>,
) -> HashMap<Pid, Vec<EffectRequest>> {
    let Some(ref shield) = self.shield else { return HashMap::new() };
    let mut blocked: HashMap<Pid, Vec<EffectRequest>> = HashMap::new();
    let mut i = 0;

    // Manual loop because we need mutable access to req.input for redaction
    // (Vec::retain only gives shared references)
    while i < effects.len() {
        let payload_bytes = serde_json::to_vec(&effects[i].1.input).unwrap_or_default();
        let result = zeptoshield::scan(&payload_bytes, shield);
        self.metrics.inc("shield.scanned");
        match result.decision {
            Decision::Deny(_reason) => {
                self.metrics.inc("shield.blocked");
                let (pid, req) = effects.remove(i);
                blocked.entry(pid).or_default().push(req);
                // don't increment i — next element shifted into position
            }
            Decision::Redacted(new_payload) => {
                match serde_json::from_slice(&new_payload) {
                    Ok(sanitized) => {
                        effects[i].1.input = sanitized;
                        self.metrics.inc("shield.redacted");
                        i += 1;
                    }
                    Err(_) => {
                        self.metrics.inc("shield.blocked");
                        let (pid, req) = effects.remove(i);
                        blocked.entry(pid).or_default().push(req);
                    }
                }
            }
            Decision::Allow => {
                i += 1;
            }
        }
    }

    blocked
}
```

**Usage in `tick()`:**

```rust
// Step 1: take effects
let mut effects = self.engine.take_outbound_effects();

// Step 1.5: shield scan (mutates effects in place)
let blocked_by_pid = self.shield_scan_effects(&mut effects);

// Step 2: build per-pid commit inputs from (now sanitized) effects
// plus any blocked effects that need durable shield journal entries.
let mut effects_by_pid = group_effects_by_pid(&effects);
let mut blocked_entries_by_pid = HashMap::<Pid, Vec<JournalEntry>>::new();

for (pid, blocked_reqs) in &blocked_by_pid {
    for req in blocked_reqs {
        blocked_entries_by_pid.entry(*pid).or_default().push(
            JournalEntry::new(
                *pid,
                JournalEntryType::EffectShieldBlocked,
                Some(make_shield_blocked_payload(req)),
            )
        );
        blocked_entries_by_pid.entry(*pid).or_default().push(
            JournalEntry::new(
                *pid,
                JournalEntryType::EffectResultRecorded,
                Some(serde_json::to_vec(&req.effect_id.raw()).unwrap()),
            )
        );
    }
}

// IMPORTANT: include pids that had only blocked effects.
// Otherwise a turn that produced no allowed effects/messages/patches would skip
// commit entirely, and the shield failure would not be durable.
let mut pids = collect_pids_from_effects_messages_patches(...);
pids.extend(blocked_entries_by_pid.keys().copied());

// Step 3: build and commit TurnCommit per pid
for pid in pids {
    let mut journal_entries = Vec::new();
    // ... existing: add StatePatched entries from patches_by_pid ...

    // Merge blocked-effect journal entries into this pid's TurnCommit
    journal_entries.extend(blocked_entries_by_pid.remove(&pid).unwrap_or_default());

    let turn = TurnCommit {
        pid,
        turn_id: next_turn_id(),
        journal_entries,
        outbound_messages: messages_by_sender.remove(&pid).unwrap_or_default(),
        effect_requests: effects_by_pid.remove(&pid).unwrap_or_default(),
        state_snapshot: self.engine.snapshot_for(pid),
    };
    executor.commit(&turn)?;
}

// Step 4: dispatch — iterates same `effects` vec (already sanitized)
for (pid, req) in effects {
    self.dispatch_effect_request(pid, req);
}

// Step 5: deliver failure results for blocked effects
for (_pid, blocked_reqs) in blocked_by_pid {
    for req in blocked_reqs {
        self.engine.deliver_effect_result(
            EffectResult::failure(req.effect_id, "blocked by shield")
        );
    }
}
```

**This ensures:**
- `effects` vec is the **single source** for both journaling and dispatch — no divergence
- Redacted effects are journaled AND dispatched with sanitized payloads
- Blocked effects are removed from `effects` before TurnCommit is built
- PIDs with only blocked effects still produce a `TurnCommit`, so shield failures are durable before delivery

### Recovery Safety for Blocked Effects

**Problem:** A process that emits an effect request moves to `WaitingEffect` state. It resumes only when an `Envelope::effect_result(...)` is pushed into its mailbox and the behavior's `handle()` observes the failure. Merely marking the effect as "completed" in the journal is not enough after a crash: recovery must be able to replay the failed result into the mailbox, not just avoid reconstructing the effect as pending.

**Solution:** Persist both:

1. `EffectShieldBlocked` — audit record with enough data to reconstruct the failed `EffectResult`
2. `EffectResultRecorded` — standard completion marker so the effect is not restored as pending

```rust
// New journal entry type (for audit only):
EffectShieldBlocked,  // "effect_shield_blocked"
```

```rust
// After shield scanning, for each blocked effect:
// 1. Audit entry — records the attempt and rejection (no raw payload),
//    but DOES include a replayable failed EffectResult
let audit_payload = serde_json::json!({
    "effect_id": req.effect_id.raw(),
    "kind": req.kind,
    "reason": "blocked by shield",
    "result": {
        "effect_id": req.effect_id.raw(),
        "status": "Failed",
        "output": null,
        "error": "blocked by shield",
    }
});
turn.journal_entries.push(JournalEntry::new(
    pid,
    JournalEntryType::EffectShieldBlocked,
    Some(serde_json::to_vec(&audit_payload).unwrap()),
));

// 2. Standard result entry — completion marker so the effect is not
//    reconstructed as pending on restart
turn.journal_entries.push(JournalEntry::new(
    pid,
    JournalEntryType::EffectResultRecorded,
    Some(serde_json::to_vec(&req.effect_id.raw()).unwrap()),
));
```

At runtime (after commit), deliver the failure result into the mailbox as normal:

```rust
for (pid, req) in blocked {
    self.engine.deliver_effect_result(
        EffectResult::failure(req.effect_id, "blocked by shield")
    );
}
```

Recovery coordinator changes:

```rust
pub struct RecoveredProcess {
    pub entry: ProcessEntry,
    pub pending_effects: Vec<PendingEffectRecovery>,
    pub recovered_effect_results: Vec<EffectResult>,  // NEW
    pub timers: Vec<TimerSpec>,
}
```

When replaying journal entries:
- `EffectResultRecorded` continues to mark the effect as completed, so it is not restored as pending
- `EffectShieldBlocked` is parsed and its embedded `result` is added to `recovered_effect_results`

Runtime recovery changes:

```rust
let recovered = coord.recover_process(pid, factory)?;
self.engine.insert_process_with_state(recovered.entry, ProcessRuntimeState::Ready);

for pending in recovered.pending_effects {
    self.engine.restore_pending_effect(pid, pending.request.clone(), pending.last_state.clone())?;
    self.dispatch_effect_request(pid, pending.request);
}

for result in recovered.recovered_effect_results {
    // New helper: enqueue a recovered result directly into the mailbox and wake
    // the process. Do NOT call deliver_effect_result() here because that path
    // requires an entry in pending_effects, and blocked effects were
    // intentionally not restored as pending.
    self.engine.enqueue_recovered_effect_result(pid, result);
}
```

**Why this works:**
- **Normal operation:** `deliver_effect_result()` pushes `Envelope::effect_result()` into the mailbox → behavior's `handle()` sees the failure → process continues
- **Crash recovery:** `EffectResultRecorded` prevents redispatch, while `EffectShieldBlocked` provides the durable failed result payload that recovery re-enqueues into the mailbox
- **Audit:** `EffectShieldBlocked` records what happened and why without storing raw input
- **No raw payload leakage:** only effect metadata and the failure result are persisted

`SchedulerRuntime` gets a new optional field:

```rust
pub struct SchedulerRuntime {
    // ... existing fields ...
    shield: Option<zeptoshield::ShieldConfig>,
}
```

### zeptopm Worker (`~/ios/zeptopm/src/worker.rs`)

Same scan pattern before sending to LLM provider. Feature-gated:

```toml
zeptoshield = { path = "../zeptoshield", optional = true }

[features]
shield = ["dep:zeptoshield"]
```

### Metrics (`src/kernel/metrics.rs`)

Three new counters, pre-registered in `Metrics::new()` (required — unregistered keys are silently dropped by `inc()`):
- `shield.scanned` — total payloads inspected (incremented for ALL scans, regardless of outcome)
- `shield.blocked` — effects denied by shield (subset of scanned)
- `shield.redacted` — effects with content redacted (subset of scanned)

### HTTP Endpoints (`src/daemon/server.rs`)

- `GET /journal/verify` → runs `journal.verify()`, returns `VerifyReport` as JSON

### TOML Configuration (`src/daemon/config.rs`)

Add new config structs to `DaemonConfig`:

```rust
#[derive(Debug, Deserialize, PartialEq)]
pub struct DaemonConfig {
    pub daemon: DaemonSection,
    #[serde(default)]
    pub agents: Vec<AgentConfig>,
    pub shield: Option<ShieldSection>,  // NEW
}

#[derive(Debug, Deserialize, Clone, PartialEq)]
pub struct ShieldSection {
    #[serde(default = "default_true")]
    pub enabled: bool,
    #[serde(default = "default_true")]
    pub use_defaults: bool,
    #[serde(default)]
    pub rules: Vec<ShieldRuleConfig>,
}

#[derive(Debug, Deserialize, Clone, PartialEq)]
pub struct ShieldRuleConfig {
    pub name: String,
    pub category: String,   // "injection", "pii", "credential", "custom"
    pub pattern: String,
    pub action: String,     // "block", "redact", "warn"
    pub severity: String,   // "critical", "high", "medium", "low"
}
```

**Threading into runtime:** In `daemon.rs`, when building `SchedulerRuntime`, convert `ShieldSection` → `zeptoshield::ShieldConfig` and pass it in. On config reload (if supported), rebuild the shield config and swap it on the runtime.

Example TOML:

```toml
[shield]
enabled = true
use_defaults = true

[[shield.rules]]
name = "block_internal_urls"
category = "custom"
pattern = "https?://internal\\."
action = "block"
severity = "high"

[[shield.rules]]
name = "redact_employee_ids"
category = "pii"
pattern = "EMP-\\d{6}"
action = "redact"
severity = "medium"
```

### zeptort Cargo.toml

```toml
# sha2 already present
zeptoshield = { path = "../zeptoshield", optional = true }

[features]
shield = ["dep:zeptoshield"]
```

## Testing Strategy

### zeptoshield tests (~40 tests)

- **Injection detection:** SQL, shell, template patterns with true positives and false negatives
- **PII detection:** Email, phone, SSN, credit card (including Luhn validation)
- **Credential detection:** AWS, GitHub, OpenAI, Anthropic key formats
- **Redaction:** Verify replaced content, byte offset correctness, multi-match redaction
- **Decision logic:** Block > Redact > Warn priority, empty payload, config-only mode
- **Defaults:** Verify all ~30 default patterns compile and match expected inputs
- **False positives:** Common text that should NOT trigger (e.g., "1=1" in math context)

### Hash-chained journal tests (~10 tests)

- Single append produces valid hash
- Batch append chains correctly within batch
- `verify()` passes on clean journal
- `verify()` fails on tampered entry (modified payload)
- `verify()` fails on deleted entry (gap in chain)
- `verify()` fails on reordered entries
- Migration backfills existing entries correctly
- First entry has `prev_hash = NULL`
- `verify_pid()` walks full chain but filters report to requested pid
- `truncate_before()` is no-op when hash chaining is active
- Atomic commit path (`commit_atomic`) produces valid hash chain
- Atomic commit path skips compaction when hash chaining is active
- `compute_hash()` is consistent across all three write paths
- Blocked effects produce both `EffectShieldBlocked` (audit + replayable failure result) and `EffectResultRecorded` (completion marker) entries
- A pid with only blocked effects still commits a turn containing shield journal entries
- Recovery coordinator reconstructs shield-blocked failures into `recovered_effect_results`

### Integration tests (~5 tests)

- Shield modifies `effects` vec before both journaling and dispatch — single source of truth
- Blocked effects journaled as `EffectShieldBlocked` (not `EffectRequested`)
- A turn with only blocked effects still commits durable shield entries before failure delivery
- Redacted effects journaled AND dispatched with sanitized payloads
- Shield blocks effect when redaction produces invalid JSON
- Recovery re-enqueues shield-blocked failure results into the mailbox without redispatching the effect
- `DaemonConfig` parses `[shield]` section and threads into SchedulerRuntime
- Shield disabled (None) passes all effects through
- Journal verify endpoint returns correct JSON
- TOML config parses shield rules correctly

## Dependency Graph

```
zeptopm ──→ zeptoshield (optional, feature = "shield")
zeptort ──→ zeptoshield (optional, feature = "shield")
zeptort ──→ sha2 (for journal hash chain, always on)
zeptoshield ──→ regex, serde
```

## What This Does NOT Cover

- **Egress proxy** — network-level traffic interception (ZeptoCapsule's CLONE_NEWNET handles network isolation)
- **Data classification taxonomy** — no formal data labeling system beyond Category enum
- **Signed audit logs** — hash chaining proves integrity, not provenance; public key signatures are a future enhancement
- **Per-process cost attribution** — budget tracking remains global; per-pid cost reporting is separate work
- **CLI commands** — `zeptort audit`, `zeptort shield` commands are future work on top of the HTTP endpoints
