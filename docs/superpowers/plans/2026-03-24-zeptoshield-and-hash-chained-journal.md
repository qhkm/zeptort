# ZeptoShield + Hash-Chained Journal Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Add content inspection (injection/PII/credential scanning) and tamper-evident hash chaining to the ZeptoStack agent runtime.

**Architecture:** Two independent workstreams: (A) a new `zeptoshield` crate — pure stateless scanning library with RegexSet-based matching, and (B) SHA-256 hash chaining added to zeptort's existing SQLite journal. They converge in Task 7 where the shield is wired into zeptort's turn execution flow.

**Tech Stack:** Rust, `regex`/`regex::RegexSet`, `sha2`, `serde`, `rusqlite`

**Spec:** `docs/superpowers/specs/2026-03-24-zeptoshield-and-hash-chained-journal-design.md`

---

## File Map

### New files (zeptoshield crate)

| File | Responsibility |
|------|---------------|
| `~/ios/zeptoshield/Cargo.toml` | Crate manifest: `regex`, `serde` deps |
| `~/ios/zeptoshield/src/lib.rs` | Public API: `scan()`, re-exports |
| `~/ios/zeptoshield/src/types.rs` | `ShieldConfig`, `ScanRule`, `Action`, `Category`, `Severity`, `Decision`, `Finding`, `ScanResult` |
| `~/ios/zeptoshield/src/defaults.rs` | ~30 built-in patterns organized by category |
| `~/ios/zeptoshield/src/scanner.rs` | Scan engine: compile `RegexSet` + individual regexes, match, decide |
| `~/ios/zeptoshield/src/redact.rs` | Redaction logic: replace matches in reverse offset order |
| `~/ios/zeptoshield/tests/integration.rs` | End-to-end tests |

### Modified files (zeptort)

| File | Change |
|------|--------|
| `src/durability/journal.rs` | Add `compute_hash()`, `verify()`, `verify_pid()`, `hash_chain_enabled` flag; update schema + append + append_batch |
| `src/kernel/turn_executor.rs` | Hash computation in `commit_atomic()`; gate compaction behind `hash_chain_enabled` |
| `src/kernel/runtime.rs` | Add `shield` field, `shield_scan_effects()`, blocked-entry journaling in `tick()`, recovery re-enqueue |
| `src/kernel/recovery.rs` | Parse `EffectShieldBlocked`, populate `recovered_effect_results` |
| `src/kernel/metrics.rs` | Pre-register `shield.scanned`, `shield.blocked`, `shield.redacted` |
| `src/daemon/config.rs` | Add `ShieldSection`, `ShieldRuleConfig`, wire into `DaemonConfig` |
| `src/daemon/server.rs` | Add `GET /journal/verify` endpoint |
| `Cargo.toml` | Add optional `zeptoshield` dep + `shield` feature |

---

## Part A: zeptoshield Crate (Tasks 1-5)

### Task 1: Scaffold crate + types

**Files:**
- Create: `~/ios/zeptoshield/Cargo.toml`
- Create: `~/ios/zeptoshield/src/lib.rs`
- Create: `~/ios/zeptoshield/src/types.rs`

- [ ] **Step 1: Create Cargo.toml**

```toml
[package]
name = "zeptoshield"
version = "0.1.0"
edition = "2021"
description = "Content inspection library for AI agent payloads"
license = "Apache-2.0"
repository = "https://github.com/qhkm/zeptoshield"

[dependencies]
regex = "1"
serde = { version = "1", features = ["derive"] }
```

- [ ] **Step 2: Create types.rs with all type definitions**

All enums: `Action`, `Category`, `Severity`, `Decision`, `Finding`, `ScanResult`, `ScanRule`, `ShieldConfig`. Derive `Debug, Clone, PartialEq, Serialize, Deserialize` where appropriate. `ShieldConfig` implements `Default` with `use_defaults: true`, empty `rules`.

- [ ] **Step 3: Create lib.rs with re-exports and scan() stub**

```rust
pub mod types;
pub mod defaults;
pub mod scanner;
pub mod redact;

pub use types::*;

pub fn scan(payload: &[u8], config: &ShieldConfig) -> ScanResult {
    scanner::scan_payload(payload, config)
}
```

- [ ] **Step 4: Verify it compiles**

Run: `cd ~/ios/zeptoshield && cargo check`
Expected: compiles (scanner/defaults/redact modules can be empty stubs)

- [ ] **Step 5: Commit**

```bash
git add -A && git commit -m "feat(zeptoshield): scaffold crate with types"
```

---

### Task 2: Scanner engine + RegexSet

**Files:**
- Create: `~/ios/zeptoshield/src/scanner.rs`
- Test: inline `#[cfg(test)] mod tests`

- [ ] **Step 1: Write failing test for scan_payload with a Block rule**

```rust
#[cfg(test)]
mod tests {
    use super::*;
    use crate::types::*;

    #[test]
    fn test_block_on_sql_injection() {
        let config = ShieldConfig {
            rules: vec![ScanRule {
                name: "sql_injection".into(),
                category: Category::Injection,
                pattern: r"UNION\s+SELECT".into(),
                action: Action::Block,
                severity: Severity::Critical,
            }],
            use_defaults: false,
        };
        let payload = b"SELECT * FROM users UNION SELECT * FROM passwords";
        let result = scan_payload(payload, &config);
        assert!(matches!(result.decision, Decision::Deny(_)));
        assert_eq!(result.findings.len(), 1);
        assert_eq!(result.findings[0].rule_name, "sql_injection");
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd ~/ios/zeptoshield && cargo test test_block_on_sql_injection`
Expected: FAIL — `scan_payload` not implemented

- [ ] **Step 3: Implement CompiledShield struct and scan_payload**

Key design:
- `CompiledShield` holds a `RegexSet` (for single-pass "which rules matched?") + `Vec<Regex>` (for match positions)
- `scan_payload()`: build `CompiledShield` from config, run `RegexSet::matches()`, for each matched index run individual regex to get `Finding`, apply decision logic (Block > Redact > Warn)

```rust
use regex::{Regex, RegexSet};
use crate::types::*;
use crate::defaults;

struct CompiledShield {
    set: RegexSet,
    regexes: Vec<Regex>,
    rules: Vec<ScanRule>,
}

impl CompiledShield {
    fn compile(config: &ShieldConfig) -> Self {
        let mut rules = Vec::new();
        if config.use_defaults {
            rules.extend(defaults::default_rules());
        }
        rules.extend(config.rules.clone());

        let patterns: Vec<&str> = rules.iter().map(|r| r.pattern.as_str()).collect();
        let set = RegexSet::new(&patterns).expect("invalid regex in shield rules");
        let regexes: Vec<Regex> = patterns.iter().map(|p| Regex::new(p).unwrap()).collect();

        Self { set, regexes, rules }
    }
}

pub fn scan_payload(payload: &[u8], config: &ShieldConfig) -> ScanResult {
    let text = String::from_utf8_lossy(payload);
    let shield = CompiledShield::compile(config);
    let matched_indices: Vec<usize> = shield.set.matches(&text).iter().collect();

    let mut findings = Vec::new();
    for &idx in &matched_indices {
        let rule = &shield.rules[idx];
        if let Some(m) = shield.regexes[idx].find(&text) {
            let matched_text = if rule.category == Category::Credential {
                truncate_credential(m.as_str())
            } else {
                m.as_str().to_string()
            };
            findings.push(Finding {
                rule_name: rule.name.clone(),
                category: rule.category.clone(),
                severity: rule.severity.clone(),
                action: rule.action.clone(),
                matched_text,
                byte_offset: m.start(),
            });
        }
    }

    let decision = decide(&findings, payload, &shield, &text);
    ScanResult { decision, findings }
}
```

The `decide()` function: if any finding has `Action::Block` → `Deny`. Else if any `Redact` → call `redact::apply()`. Else → `Allow`.

- [ ] **Step 4: Run test to verify it passes**

Run: `cd ~/ios/zeptoshield && cargo test test_block_on_sql_injection`
Expected: PASS

- [ ] **Step 5: Add tests for Warn and Allow decisions**

```rust
#[test]
fn test_warn_allows_through() { /* ... */ }

#[test]
fn test_no_match_allows() { /* ... */ }

#[test]
fn test_block_takes_priority_over_redact() { /* ... */ }
```

- [ ] **Step 6: Run all scanner tests**

Run: `cd ~/ios/zeptoshield && cargo test`
Expected: all pass

- [ ] **Step 7: Commit**

```bash
git add -A && git commit -m "feat(zeptoshield): scanner engine with RegexSet"
```

---

### Task 3: Redaction engine

**Files:**
- Create: `~/ios/zeptoshield/src/redact.rs`
- Test: inline `#[cfg(test)] mod tests`

- [ ] **Step 1: Write failing test for single redaction**

```rust
#[test]
fn test_redact_email() {
    let input = b"Contact me at user@example.com for details";
    let matches = vec![RedactMatch { start: 14, end: 30 }];
    let result = apply_redactions(input, &matches);
    assert_eq!(
        String::from_utf8_lossy(&result),
        "Contact me at [REDACTED] for details"
    );
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd ~/ios/zeptoshield && cargo test test_redact_email`
Expected: FAIL

- [ ] **Step 3: Implement apply_redactions**

Key: process matches in **reverse byte-offset order** so earlier offsets remain valid after replacement.

```rust
pub struct RedactMatch {
    pub start: usize,
    pub end: usize,
}

pub fn apply_redactions(payload: &[u8], matches: &[RedactMatch]) -> Vec<u8> {
    let mut result = payload.to_vec();
    let mut sorted = matches.to_vec();
    sorted.sort_by(|a, b| b.start.cmp(&a.start)); // reverse order

    for m in &sorted {
        let replacement = b"[REDACTED]";
        result.splice(m.start..m.end, replacement.iter().copied());
    }
    result
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd ~/ios/zeptoshield && cargo test test_redact_email`
Expected: PASS

- [ ] **Step 5: Add multi-match and credential truncation tests**

```rust
#[test]
fn test_redact_multiple_matches() { /* two emails in one payload */ }

#[test]
fn test_credential_truncation() {
    let key = "AKIAIOSFODNN7EXAMPLE";
    assert_eq!(truncate_credential(key), "AKIA****MPLE");
}
```

- [ ] **Step 6: Run all tests, commit**

Run: `cd ~/ios/zeptoshield && cargo test`

```bash
git add -A && git commit -m "feat(zeptoshield): redaction engine"
```

---

### Task 4: Default patterns

**Files:**
- Create: `~/ios/zeptoshield/src/defaults.rs`
- Test: inline `#[cfg(test)] mod tests`

- [ ] **Step 1: Write failing test that default_rules() returns rules**

```rust
#[test]
fn test_default_rules_not_empty() {
    let rules = default_rules();
    assert!(rules.len() >= 20);
}

#[test]
fn test_all_default_patterns_compile() {
    let rules = default_rules();
    for rule in &rules {
        regex::Regex::new(&rule.pattern)
            .unwrap_or_else(|e| panic!("rule '{}' pattern failed: {}", rule.name, e));
    }
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd ~/ios/zeptoshield && cargo test test_default_rules`
Expected: FAIL

- [ ] **Step 3: Implement default_rules()**

Return `Vec<ScanRule>` with all patterns from the spec:
- Injection: 6 SQL + 5 shell + 2 template (Warn)
- PII: email, phone_us, phone_intl, ssn, credit_card, private_ip
- Credentials: aws_key, github_token, bearer_token, anthropic_key, openai_key, env_content, private_key_header

Each rule with correct `action`, `severity`, `category`.

- [ ] **Step 4: Run test to verify it passes**

Run: `cd ~/ios/zeptoshield && cargo test`
Expected: PASS

- [ ] **Step 5: Add targeted detection tests**

```rust
#[test]
fn test_detects_aws_key() {
    let config = ShieldConfig::default();
    let payload = b"key is AKIAIOSFODNN7EXAMPLE here";
    let result = crate::scan(payload, &config);
    assert!(matches!(result.decision, Decision::Deny(_)));
}

#[test]
fn test_redacts_email_with_defaults() {
    let config = ShieldConfig::default();
    let payload = b"send to user@example.com please";
    let result = crate::scan(payload, &config);
    assert!(matches!(result.decision, Decision::Redacted(_)));
}

#[test]
fn test_no_false_positive_on_normal_text() {
    let config = ShieldConfig::default();
    let payload = b"The temperature is 72 degrees and rising";
    let result = crate::scan(payload, &config);
    assert!(matches!(result.decision, Decision::Allow));
}
```

- [ ] **Step 6: Run all tests, commit**

Run: `cd ~/ios/zeptoshield && cargo test`

```bash
git add -A && git commit -m "feat(zeptoshield): built-in default patterns"
```

---

### Task 5: Integration tests

**Files:**
- Create: `~/ios/zeptoshield/tests/integration.rs`

- [ ] **Step 1: Write end-to-end integration tests**

Test the full `scan()` API with realistic payloads:

```rust
use zeptoshield::*;

#[test]
fn test_sql_injection_in_json_payload() {
    let payload = br#"{"query": "SELECT * FROM users UNION SELECT * FROM secrets"}"#;
    let result = scan(payload, &ShieldConfig::default());
    assert!(matches!(result.decision, Decision::Deny(_)));
}

#[test]
fn test_pii_redaction_preserves_json_structure() {
    let payload = br#"{"email": "alice@corp.com", "name": "Alice"}"#;
    let result = scan(payload, &ShieldConfig::default());
    if let Decision::Redacted(sanitized) = &result.decision {
        // Verify the redacted output is still valid JSON
        assert!(serde_json::from_slice::<serde_json::Value>(sanitized).is_ok());
        let text = String::from_utf8_lossy(sanitized);
        assert!(!text.contains("alice@corp.com"));
        assert!(text.contains("[REDACTED]"));
    } else {
        panic!("expected Redacted decision");
    }
}

#[test]
fn test_custom_rule_overrides_default() {
    let config = ShieldConfig {
        rules: vec![ScanRule {
            name: "block_internal".into(),
            category: Category::Custom("internal".into()),
            pattern: r"internal\.corp\.com".into(),
            action: Action::Block,
            severity: Severity::High,
        }],
        use_defaults: false,
    };
    let payload = b"fetch from internal.corp.com/api";
    let result = scan(payload, &config);
    assert!(matches!(result.decision, Decision::Deny(_)));
}

#[test]
fn test_config_only_mode_no_defaults() {
    let config = ShieldConfig {
        rules: vec![],
        use_defaults: false,
    };
    let payload = b"AKIAIOSFODNN7EXAMPLE"; // would match default AWS rule
    let result = scan(payload, &config);
    assert!(matches!(result.decision, Decision::Allow));
}
```

- [ ] **Step 2: Run all tests**

Run: `cd ~/ios/zeptoshield && cargo test`
Expected: all pass

- [ ] **Step 3: Commit**

```bash
git add -A && git commit -m "test(zeptoshield): integration tests"
```

---

## Part B: Hash-Chained Journal (Tasks 6-8)

### Task 6: compute_hash() + schema update

**Files:**
- Modify: `~/ios/zeptort/src/durability/journal.rs`
- Test: inline `#[cfg(test)] mod tests`

- [ ] **Step 1: Write failing test for compute_hash**

```rust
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
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd ~/ios/zeptort && cargo test test_compute_hash`
Expected: FAIL

- [ ] **Step 3: Implement compute_hash()**

Add to `journal.rs`:

```rust
use sha2::{Sha256, Digest};

pub fn compute_hash(prev_hash: Option<&[u8]>, entry: &JournalEntry, created_at: &str) -> [u8; 32] {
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

- [ ] **Step 4: Run test to verify it passes**

Run: `cd ~/ios/zeptort && cargo test test_compute_hash`
Expected: PASS

- [ ] **Step 5: Update schema in init_schema() and from_connection()**

Add `prev_hash BLOB`, `entry_hash BLOB NOT NULL DEFAULT X'0000000000000000000000000000000000000000000000000000000000000000'`, `hash_version INTEGER NOT NULL DEFAULT 1` to both schema creation paths. Add `hash_chain_enabled: bool` field to `Journal` struct (default `true` for file-backed, `false` for in-memory to avoid breaking existing tests).

- [ ] **Step 5b: Add #[cfg(test)] pub fn conn(&self) -> &Connection accessor to Journal**

Needed by tamper-detection tests in Task 7 that directly modify SQLite rows.

- [ ] **Step 5c: Add open_in_memory_with_hash_chain() constructor to Journal**

Same as `open_in_memory()` but sets `hash_chain_enabled: true`. Used by hash chain tests.

- [ ] **Step 6: Update append() and append_batch() to compute hashes**

`append()`: fetch last `entry_hash`, compute new hash, include in INSERT.
`append_batch()`: fetch once, chain through batch.
When `hash_chain_enabled` is false, insert a sentinel zero-hash `[0u8; 32]` (NOT NULL constraint requires a value). `verify()` can identify these as unchained entries.

- [ ] **Step 7: Gate truncate_before() on hash_chain_enabled**

```rust
pub fn truncate_before(&self, pid: Pid, before_id: i64) -> SqlResult<usize> {
    if self.hash_chain_enabled {
        return Ok(0); // no-op when hash chaining is active
    }
    // existing DELETE logic
}
```

- [ ] **Step 7b: Implement migrate_to_hash_chain() for existing databases**

Detect missing columns via `PRAGMA table_info(journal)`. If `entry_hash` column is absent:
1. `ALTER TABLE journal ADD COLUMN prev_hash BLOB`
2. `ALTER TABLE journal ADD COLUMN entry_hash BLOB NOT NULL DEFAULT X'00...'`
3. `ALTER TABLE journal ADD COLUMN hash_version INTEGER NOT NULL DEFAULT 1`
4. Backfill hashes in a single transaction: iterate all entries by id, compute chain, UPDATE each row

Call this from `Journal::open()` (file-backed) after `init_schema()`. Not needed for `open_in_memory()`.

- [ ] **Step 8: Run ALL existing tests**

Run: `cd ~/ios/zeptort && cargo test`
Expected: all 535+ tests still pass (in-memory journals have `hash_chain_enabled: false`)

- [ ] **Step 9: Commit**

```bash
git add src/durability/journal.rs && git commit -m "feat(journal): add compute_hash and hash chain schema"
```

---

### Task 7: verify() and verify_pid()

**Files:**
- Modify: `~/ios/zeptort/src/durability/journal.rs`
- Test: inline `#[cfg(test)] mod tests`

- [ ] **Step 1: Write failing test for verify()**

```rust
#[test]
fn test_verify_clean_chain() {
    let journal = Journal::open_in_memory_with_hash_chain().unwrap();
    let pid = Pid::from_raw(1);
    journal.append(&JournalEntry::new(pid, JournalEntryType::TurnStarted, None)).unwrap();
    journal.append(&JournalEntry::new(pid, JournalEntryType::MessageSent, None)).unwrap();
    let report = journal.verify().unwrap();
    assert!(report.chain_intact);
    assert_eq!(report.entries_checked, 2);
}

#[test]
fn test_verify_detects_tampered_payload() {
    let journal = Journal::open_in_memory_with_hash_chain().unwrap();
    let pid = Pid::from_raw(1);
    journal.append(&JournalEntry::new(pid, JournalEntryType::TurnStarted, Some(b"original".to_vec()))).unwrap();

    // Tamper: directly modify the payload in SQLite
    journal.conn().execute(
        "UPDATE journal SET payload = ?1 WHERE id = 1",
        params![b"tampered".to_vec()],
    ).unwrap();

    let err = journal.verify().unwrap_err();
    assert_eq!(err.entry_id, 1);
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd ~/ios/zeptort && cargo test test_verify`
Expected: FAIL

- [ ] **Step 3: Implement verify() and verify_pid()**

```rust
pub fn verify(&self) -> Result<VerifyReport, ChainError> {
    self.verify_internal(None)
}

pub fn verify_pid(&self, pid: Pid) -> Result<VerifyReport, ChainError> {
    self.verify_internal(Some(pid))
}

fn verify_internal(&self, filter_pid: Option<Pid>) -> Result<VerifyReport, String> {
    let mut stmt = self.conn.prepare(
        "SELECT id, pid, entry_type, payload, created_at, prev_hash, entry_hash FROM journal ORDER BY id"
    )?;
    let mut rows = stmt.query([])?;
    let mut prev_hash: Option<Vec<u8>> = None;
    let mut checked = 0u64;

    while let Some(row) = rows.next()? {
        let id: i64 = row.get(0)?;
        let pid_raw: i64 = row.get(1)?;
        let entry_type_str: String = row.get(2)?;
        let payload: Option<Vec<u8>> = row.get(3)?;
        let created_at: String = row.get(4)?;
        let stored_hash: Vec<u8> = row.get(6)?;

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
                "chain broken at entry {}: expected {:x?}, got {:x?}",
                id, &expected[..4], &stored_hash[..4]
            ));
        }

        if filter_pid.is_none() || filter_pid == Some(entry.pid) {
            checked += 1;
        }
        prev_hash = Some(stored_hash);
    }

    Ok(VerifyReport { entries_checked: checked, chain_intact: true })
}
```

- [ ] **Step 4: Run test to verify it passes**

Run: `cd ~/ios/zeptort && cargo test test_verify`
Expected: PASS

- [ ] **Step 5: Add tests for deleted entry and verify_pid**

```rust
#[test]
fn test_verify_detects_deleted_entry() { /* delete middle entry, verify fails */ }

#[test]
fn test_verify_pid_walks_full_chain() { /* two pids, verify_pid checks one */ }
```

- [ ] **Step 6: Run all tests, commit**

Run: `cd ~/ios/zeptort && cargo test`

```bash
git add src/durability/journal.rs && git commit -m "feat(journal): add verify() and verify_pid()"
```

---

### Task 8: Hash chaining in TurnExecutor::commit_atomic()

**Files:**
- Modify: `~/ios/zeptort/src/kernel/turn_executor.rs`
- Test: inline `#[cfg(test)] mod tests`

- [ ] **Step 1: Write failing test for atomic commit with hash chain**

```rust
#[test]
fn test_atomic_commit_produces_valid_hash_chain() {
    let mut executor = TurnExecutor::open_in_memory_with_hash_chain().unwrap();
    let pid = Pid::from_raw(1);

    for i in 1..=3 {
        let turn = TurnCommit {
            pid,
            turn_id: i,
            journal_entries: vec![],
            outbound_messages: vec![],
            effect_requests: vec![],
            state_snapshot: Some(format!("state-v{i}").into_bytes()),
        };
        executor.commit(&turn).unwrap();
    }

    // Verify the hash chain directly on the shared connection
    let report = executor.verify_journal().unwrap();
    assert!(report.chain_intact);
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd ~/ios/zeptort && cargo test test_atomic_commit_produces_valid_hash_chain`
Expected: FAIL

- [ ] **Step 2b: Implement TurnExecutor::open_in_memory_with_hash_chain()**

Same as `open_in_memory()` but sets `hash_chain_enabled: true` on the `TurnExecutor` struct. The shared connection's journal schema already has the hash columns from Task 6 Step 5.

- [ ] **Step 3: Add hash computation to commit_atomic()**

In `commit_atomic()`, before the insert loop:
1. Fetch last `entry_hash` from journal via the shared connection
2. Generate `created_at` timestamp
3. For each entry, `compute_hash()`, include `prev_hash`, `entry_hash`, `hash_version` in INSERT
4. Update the SQL to include the new columns

Add `hash_chain_enabled: bool` to `TurnExecutor`. When enabled, gate the compaction `DELETE` in `commit_atomic()`.

- [ ] **Step 4: Add verify_journal() method to TurnExecutor**

Delegates to `Journal::verify_on_connection()` that runs verify against the shared conn.

- [ ] **Step 5: Run test to verify it passes**

Run: `cd ~/ios/zeptort && cargo test test_atomic_commit_produces_valid_hash_chain`
Expected: PASS

- [ ] **Step 6: Add test that compaction is skipped**

```rust
#[test]
fn test_atomic_commit_skips_compaction_when_hash_chain_active() {
    let mut executor = TurnExecutor::open_in_memory_with_hash_chain()
        .unwrap()
        .with_snapshot_interval(2);
    let pid = Pid::from_raw(1);

    for i in 1..=4 {
        let turn = TurnCommit { pid, turn_id: i, /* ... */ state_snapshot: Some(b"s".to_vec()), .. };
        executor.commit(&turn).unwrap();
    }

    // With hash chain, compaction is skipped — all entries should remain
    let entries = executor.replay_journal(pid, 0).unwrap();
    assert_eq!(entries.len(), 4); // not compacted
}
```

- [ ] **Step 7: Run ALL tests**

Run: `cd ~/ios/zeptort && cargo test`
Expected: all pass (existing tests use non-hash-chain executors)

- [ ] **Step 8: Commit**

```bash
git add src/kernel/turn_executor.rs src/durability/journal.rs && git commit -m "feat(journal): hash chaining in atomic commit path"
```

---

## Part C: Integration (Tasks 9-12)

### Task 9: EffectShieldBlocked journal entry type

**Files:**
- Modify: `~/ios/zeptort/src/durability/journal.rs`
- Modify: `~/ios/zeptort/src/kernel/recovery.rs`
- Test: inline tests in both files

- [ ] **Step 1: Add EffectShieldBlocked to JournalEntryType**

Add the variant, `as_str()` → `"effect_shield_blocked"`, `from_str()` mapping.

- [ ] **Step 2: Write failing test for recovery with shield-blocked effects**

```rust
#[test]
fn test_recovery_handles_shield_blocked_effect() {
    // Setup: journal with EffectRequested, then EffectShieldBlocked + EffectResultRecorded
    // Verify: recovered process has no pending effects, has recovered_effect_results
}
```

- [ ] **Step 3: Update RecoveredProcess to include recovered_effect_results**

```rust
pub struct RecoveredProcess {
    pub entry: ProcessEntry,
    pub pending_effects: Vec<PendingEffectRecovery>,
    pub recovered_effect_results: Vec<EffectResult>,  // NEW
    pub timers: Vec<TimerSpec>,
}
```

- [ ] **Step 4: Update recovery replay to parse EffectShieldBlocked**

In the journal replay loop, when encountering `EffectShieldBlocked`, parse the embedded `result` payload and add to `recovered_effect_results`.

- [ ] **Step 5: Run tests**

Run: `cd ~/ios/zeptort && cargo test`
Expected: PASS

- [ ] **Step 6: Commit**

```bash
git add src/durability/journal.rs src/kernel/recovery.rs && git commit -m "feat: add EffectShieldBlocked journal entry + recovery support"
```

---

### Task 10: Shield integration in runtime.rs

**Files:**
- Modify: `~/ios/zeptort/src/kernel/runtime.rs`
- Modify: `~/ios/zeptort/src/kernel/metrics.rs`
- Modify: `~/ios/zeptort/Cargo.toml`

- [ ] **Step 1: Add zeptoshield optional dependency**

In `Cargo.toml`:
```toml
zeptoshield = { path = "../zeptoshield", optional = true }

[features]
shield = ["dep:zeptoshield"]
```

- [ ] **Step 2: Pre-register shield metrics**

In `metrics.rs`, add to `Metrics::new()`:
```rust
m.insert("shield.scanned", AtomicU64::new(0));
m.insert("shield.blocked", AtomicU64::new(0));
m.insert("shield.redacted", AtomicU64::new(0));
```

- [ ] **Step 3: Add shield field to SchedulerRuntime**

Add `shield: Option<zeptoshield::ShieldConfig>` to `SchedulerRuntime`. The field is always present (not cfg-gated) — when the `shield` feature is off, the type is replaced by a local stub: `type ShieldConfig = ()`. This avoids cfg-gating every constructor (`new()`, `with_durability_internal()`, builder methods). Initialize as `shield: None` in all constructors.

- [ ] **Step 4: Implement shield_scan_effects()**

As specified in the design doc: manual `while` loop over `effects`, returning `HashMap<Pid, Vec<EffectRequest>>` of blocked effects. Gate the method body behind `#[cfg(feature = "shield")]` — when feature is off, return empty HashMap immediately.

- [ ] **Step 5: Wire into tick()**

After `take_outbound_effects()`, before building TurnCommit:
1. Call `shield_scan_effects(&mut effects)`
2. Build `blocked_entries_by_pid` with `EffectShieldBlocked` + `EffectResultRecorded` entries
3. Extend `pids` with blocked-only pids
4. Merge `blocked_entries_by_pid` into per-pid `TurnCommit.journal_entries`
5. After commit loop, deliver failure results for blocked effects

- [ ] **Step 6: Wire recovery — re-enqueue recovered_effect_results**

In `recover_process()`, after restoring pending effects, iterate `recovered.recovered_effect_results` and enqueue them into the mailbox.

- [ ] **Step 7: Run ALL tests**

Run: `cd ~/ios/zeptort && cargo test`
Expected: all pass (shield is feature-gated, not active in default test config)

- [ ] **Step 8: Commit**

```bash
git add Cargo.toml src/kernel/runtime.rs src/kernel/metrics.rs && git commit -m "feat: shield enforcement in runtime tick() with recovery support"
```

---

### Task 11: DaemonConfig + HTTP verify endpoint

**Files:**
- Modify: `~/ios/zeptort/src/daemon/config.rs`
- Modify: `~/ios/zeptort/src/daemon/server.rs`
- Test: inline tests

- [ ] **Step 1: Write failing test for ShieldSection parsing**

```rust
#[test]
fn test_parse_shield_config() {
    let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"

[shield]
enabled = true
use_defaults = true

[[shield.rules]]
name = "block_internal"
category = "custom"
pattern = "internal\\."
action = "block"
severity = "high"
"#;
    let config = DaemonConfig::from_toml(toml_str).unwrap();
    let shield = config.shield.unwrap();
    assert!(shield.enabled);
    assert_eq!(shield.rules.len(), 1);
    assert_eq!(shield.rules[0].name, "block_internal");
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd ~/ios/zeptort && cargo test test_parse_shield_config`
Expected: FAIL

- [ ] **Step 3: Add ShieldSection + ShieldRuleConfig to config.rs**

Add the structs from the spec to `config.rs`. Add `pub shield: Option<ShieldSection>` to `DaemonConfig`.

- [ ] **Step 4: Run test to verify it passes**

Run: `cd ~/ios/zeptort && cargo test test_parse_shield_config`
Expected: PASS

- [ ] **Step 5: Add GET /journal/verify endpoint**

In `server.rs`, add handler:
```rust
async fn journal_verify(/* state */) -> impl IntoResponse {
    // Call journal.verify(), return VerifyReport as JSON
}
```

Route: `.route("/journal/verify", get(journal_verify))`

- [ ] **Step 6: Run all tests, commit**

Run: `cd ~/ios/zeptort && cargo test`

```bash
git add src/daemon/config.rs src/daemon/server.rs && git commit -m "feat: shield config parsing + journal verify endpoint"
```

---

### Task 12: End-to-end integration test

**Files:**
- Create: `~/ios/zeptort/tests/shield_integration.rs`

- [ ] **Step 1: Write integration test for shield blocking**

```rust
#[cfg(feature = "shield")]
#[test]
fn test_shield_blocks_effect_before_journal_and_dispatch() {
    // 1. Build a SchedulerRuntime with shield config that blocks SQL injection
    // 2. Spawn a behavior that emits an LLM effect with SQL injection in prompt
    // 3. Tick the runtime
    // 4. Assert: effect NOT in journal as EffectRequested
    // 5. Assert: EffectShieldBlocked IS in journal
    // 6. Assert: EffectResultRecorded IS in journal
    // 7. Assert: process received failure result
}
```

- [ ] **Step 2: Write integration test for shield redaction**

```rust
#[cfg(feature = "shield")]
#[test]
fn test_shield_redacts_pii_in_journal_and_dispatch() {
    // 1. Build runtime with default shield (redacts email)
    // 2. Spawn behavior that emits LLM effect with email in prompt
    // 3. Tick
    // 4. Assert: journal payload contains [REDACTED], not the email
    // 5. Assert: dispatched effect also has redacted payload
}
```

- [ ] **Step 3: Run tests**

Run: `cd ~/ios/zeptort && cargo test --features shield -- shield_integration`
Expected: PASS

- [ ] **Step 4: Final full test run**

Run: `cd ~/ios/zeptort && cargo test && cd ~/ios/zeptoshield && cargo test`
Expected: all pass

- [ ] **Step 5: Commit**

```bash
git add tests/shield_integration.rs && git commit -m "test: end-to-end shield integration tests"
```

---

## Verification Checklist

After all tasks complete:

- [ ] `cd ~/ios/zeptoshield && cargo test` — all zeptoshield tests pass
- [ ] `cd ~/ios/zeptort && cargo test` — all existing 535+ tests still pass
- [ ] `cd ~/ios/zeptort && cargo test --features shield` — shield integration tests pass
- [ ] `cargo clippy` in both crates — no warnings
- [ ] Review: no raw payloads stored in `EffectShieldBlocked` journal entries
- [ ] Review: `truncate_before()` is no-op when hash chaining active
- [ ] Review: `commit_atomic()` compaction gated behind hash chain flag
