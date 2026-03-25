# Context-Aware Scanning Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replace full-payload scanning with per-field extraction based on EffectKind, eliminating false positives from structural fields.

**Architecture:** The runtime extracts untrusted fields per EffectKind (hardcoded defaults + TOML override), scans each independently via `zeptoshield::scan_field()`, then applies targeted redaction using `ExtractedValueKind` to preserve JSON types. A path tokenizer handles nested dots, array wildcards, object wildcards, and escaping.

**Tech Stack:** Rust, `serde_json`, `regex` (existing), zeptoshield + zeptort

**Spec:** `docs/superpowers/specs/2026-03-24-context-aware-scanning-design.md`

---

## File Map

### Modified files (zeptoshield)

| File | Change |
|---|---|
| `~/ios/zeptoshield/src/types.rs` | Add `field_path: Option<String>` to `Finding` |
| `~/ios/zeptoshield/src/lib.rs` | Add `scan_field()` |
| `~/ios/zeptoshield/src/scanner.rs` | Set `field_path: None` in Finding construction |

### Modified files (zeptort)

| File | Change |
|---|---|
| `src/core/effect.rs` | Add `policy_key()` to `EffectKind` |
| `src/kernel/runtime.rs` | `ExtractedField`/`ExtractedValueKind`, path tokenizer, `extract_path()`, `set_json_field()`, `extract_scannable_fields()`, updated `shield_scan_effects()`, `shield_field_policy` field + constructors |
| `src/daemon/config.rs` | `field_policy` on `ShieldSection`, `validate_field_policy()` |

---

## Task 1: zeptoshield — field_path on Finding + scan_field()

**Files:**
- Modify: `~/ios/zeptoshield/src/types.rs`
- Modify: `~/ios/zeptoshield/src/scanner.rs`
- Modify: `~/ios/zeptoshield/src/lib.rs`

- [ ] **Step 1: Write failing tests**

In `src/lib.rs`, add at the bottom:

```rust
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_scan_field_stamps_field_path() {
        let config = ShieldConfig {
            rules: vec![ScanRule {
                name: "email".into(),
                category: Category::Pii,
                pattern: r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}".into(),
                action: Action::Redact,
                severity: Severity::High,
            }],
            use_defaults: false,
        };
        let result = scan_field(b"user@test.com", &config, "prompt");
        assert_eq!(result.findings[0].field_path, Some("prompt".to_string()));
    }

    #[test]
    fn test_scan_leaves_field_path_none() {
        let config = ShieldConfig {
            rules: vec![ScanRule {
                name: "email".into(),
                category: Category::Pii,
                pattern: r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}".into(),
                action: Action::Redact,
                severity: Severity::High,
            }],
            use_defaults: false,
        };
        let result = scan(b"user@test.com", &config);
        assert_eq!(result.findings[0].field_path, None);
    }
}
```

- [ ] **Step 2: Run tests to verify they fail**

Run: `cd ~/ios/zeptoshield && cargo test`
Expected: compilation error — `Finding` has no `field_path` field

- [ ] **Step 3: Add `field_path: Option<String>` to Finding in types.rs**

Add the field after `byte_offset`. Set it to `None`.

- [ ] **Step 4: Update scanner.rs Finding construction**

Find the `Finding { ... }` construction in `scan_payload()` and add `field_path: None`.

- [ ] **Step 5: Add scan_field() to lib.rs**

```rust
pub fn scan_field(payload: &[u8], config: &ShieldConfig, field_path: &str) -> ScanResult {
    let mut result = scan(payload, config);
    for finding in &mut result.findings {
        finding.field_path = Some(field_path.to_string());
    }
    result
}
```

- [ ] **Step 6: Run tests**

Run: `cd ~/ios/zeptoshield && cargo test`
Expected: all pass (existing 45 + 2 new)

- [ ] **Step 7: Commit**

```bash
cd ~/ios/zeptoshield && git add -A && git commit -m "feat(zeptoshield): add field_path to Finding + scan_field()"
```

---

## Task 2: policy_key() on EffectKind

**Files:**
- Modify: `~/ios/zeptort/src/core/effect.rs`

- [ ] **Step 1: Write failing test**

Add to `#[cfg(test)] mod tests` in `effect.rs`:

```rust
#[test]
fn test_policy_key_stable_strings() {
    assert_eq!(EffectKind::LlmCall.policy_key(), "LlmCall");
    assert_eq!(EffectKind::Http.policy_key(), "Http");
    assert_eq!(EffectKind::DbQuery.policy_key(), "DbQuery");
    assert_eq!(EffectKind::Custom("anything".into()).policy_key(), "Custom");
}
```

- [ ] **Step 2: Run test to verify it fails**

Run: `cd ~/ios/zeptort && cargo test test_policy_key`
Expected: FAIL — no method `policy_key`

- [ ] **Step 3: Implement policy_key()**

Add to `impl EffectKind` in `effect.rs`:

```rust
pub fn policy_key(&self) -> &str {
    match self {
        Self::LlmCall => "LlmCall",
        Self::Http => "Http",
        Self::DbQuery => "DbQuery",
        Self::DbWrite => "DbWrite",
        Self::CliExec => "CliExec",
        Self::SandboxExec => "SandboxExec",
        Self::BrowserAutomation => "BrowserAutomation",
        Self::PublishEvent => "PublishEvent",
        Self::HumanApproval => "HumanApproval",
        Self::HumanInput => "HumanInput",
        Self::SleepUntil => "SleepUntil",
        Self::Spawn => "Spawn",
        Self::ObjectFetch => "ObjectFetch",
        Self::ObjectPut => "ObjectPut",
        Self::ObjectDelete => "ObjectDelete",
        Self::VectorSearch => "VectorSearch",
        Self::Custom(_) => "Custom",
    }
}
```

- [ ] **Step 4: Run tests**

Run: `cd ~/ios/zeptort && cargo test test_policy_key`
Expected: PASS

- [ ] **Step 5: Commit**

```bash
cd ~/ios/zeptort && git add src/core/effect.rs && git commit -m "feat: add policy_key() to EffectKind"
```

---

## Task 3: Path tokenizer — extract_path() and set_json_field()

This is the core algorithmic piece. Both functions share the same path grammar:
- Object segment: `headers`
- Nested dot-path: `metadata.user.email`
- Array wildcard: `messages[]` (iterates all elements, or filtered by role for LlmCall)
- Object wildcard (final segment only): `headers.*`
- Array index: `messages[0]`
- Escaping: `\.` literal dot, `\[` literal bracket, `\\` literal backslash, `\*` literal asterisk

**Files:**
- Modify: `~/ios/zeptort/src/kernel/runtime.rs`

- [ ] **Step 1: Define PathSegment enum and tokenize function**

Add to `runtime.rs` (gated behind `#[cfg(feature = "shield")]`):

```rust
#[derive(Debug, Clone, PartialEq)]
enum PathSegment {
    Key(String),          // "headers", "prompt"
    ArrayWildcard,        // "[]" — iterate all elements
    ArrayIndex(usize),    // "[0]" — specific element
    ObjectWildcard,       // "*" — iterate all object keys (final segment only)
}

/// Tokenize a field policy path into segments.
/// Handles escaping: \. \[ \] \\ \*
fn tokenize_path(path: &str) -> Vec<PathSegment> {
    // Implementation: walk chars, accumulate key buffer, detect [] and * and .
}
```

- [ ] **Step 2: Write tests for tokenizer**

```rust
#[test]
fn test_tokenize_simple_key() {
    assert_eq!(tokenize_path("prompt"), vec![PathSegment::Key("prompt".into())]);
}

#[test]
fn test_tokenize_nested_dot_path() {
    assert_eq!(tokenize_path("metadata.user.email"), vec![
        PathSegment::Key("metadata".into()),
        PathSegment::Key("user".into()),
        PathSegment::Key("email".into()),
    ]);
}

#[test]
fn test_tokenize_array_wildcard() {
    assert_eq!(tokenize_path("messages[].content"), vec![
        PathSegment::Key("messages".into()),
        PathSegment::ArrayWildcard,
        PathSegment::Key("content".into()),
    ]);
}

#[test]
fn test_tokenize_array_index() {
    assert_eq!(tokenize_path("messages[0].content"), vec![
        PathSegment::Key("messages".into()),
        PathSegment::ArrayIndex(0),
        PathSegment::Key("content".into()),
    ]);
}

#[test]
fn test_tokenize_object_wildcard() {
    assert_eq!(tokenize_path("headers.*"), vec![
        PathSegment::Key("headers".into()),
        PathSegment::ObjectWildcard,
    ]);
}

#[test]
fn test_tokenize_escaped_dot() {
    assert_eq!(tokenize_path(r"headers.X-Trace\.Id"), vec![
        PathSegment::Key("headers".into()),
        PathSegment::Key("X-Trace.Id".into()),
    ]);
}
```

- [ ] **Step 3: Implement tokenize_path()**

```rust
fn tokenize_path(path: &str) -> Vec<PathSegment> {
    let mut segments = vec![];
    let mut buf = String::new();
    let mut chars = path.chars().peekable();

    while let Some(ch) = chars.next() {
        match ch {
            '\\' => {
                // Escape: next char is literal
                if let Some(next) = chars.next() {
                    buf.push(next);
                }
            }
            '.' => {
                // Flush buffer as Key (if non-empty)
                if !buf.is_empty() {
                    segments.push(PathSegment::Key(std::mem::take(&mut buf)));
                }
            }
            '[' => {
                // Flush any preceding key
                if !buf.is_empty() {
                    segments.push(PathSegment::Key(std::mem::take(&mut buf)));
                }
                // Collect until ']'
                let mut bracket_buf = String::new();
                while let Some(&next) = chars.peek() {
                    if next == ']' { chars.next(); break; }
                    bracket_buf.push(next);
                    chars.next();
                }
                if bracket_buf.is_empty() {
                    segments.push(PathSegment::ArrayWildcard);
                } else if let Ok(idx) = bracket_buf.parse::<usize>() {
                    segments.push(PathSegment::ArrayIndex(idx));
                }
                // Skip trailing dot after ']' if present
                if chars.peek() == Some(&'.') { chars.next(); }
            }
            '*' => {
                if !buf.is_empty() {
                    segments.push(PathSegment::Key(std::mem::take(&mut buf)));
                }
                segments.push(PathSegment::ObjectWildcard);
            }
            _ => {
                buf.push(ch);
            }
        }
    }
    // Flush remaining buffer
    if !buf.is_empty() {
        segments.push(PathSegment::Key(buf));
    }
    segments
}
```

- [ ] **Step 4: Run tokenizer tests**

Run: `cd ~/ios/zeptort && cargo test --features shield -- test_tokenize`
Expected: all PASS

- [ ] **Step 5: Implement extract_path()**

```rust
fn extract_path(kind: &EffectKind, input: &serde_json::Value, path: &str) -> Vec<ExtractedField> {
    let segments = tokenize_path(path);
    let mut results = vec![];
    extract_recursive(kind, input, &segments, 0, String::new(), path, &mut results);
    results
}

fn extract_recursive(
    kind: &EffectKind,
    current: &serde_json::Value,
    segments: &[PathSegment],
    seg_idx: usize,
    path_prefix: String,
    original_path: &str,  // needed for LlmCall user-role filter
    results: &mut Vec<ExtractedField>,
) {
    if seg_idx >= segments.len() {
        results.push(extracted_field(&path_prefix, current));
        return;
    }
    match &segments[seg_idx] {
        PathSegment::Key(key) => {
            if let Some(child) = current.get(key.as_str()) {
                let new_prefix = if path_prefix.is_empty() {
                    escape_key(key)
                } else {
                    format!("{}.{}", path_prefix, escape_key(key))
                };
                extract_recursive(kind, child, segments, seg_idx + 1, new_prefix, original_path, results);
            }
        }
        PathSegment::ArrayWildcard => {
            if let Some(arr) = current.as_array() {
                for (i, item) in arr.iter().enumerate() {
                    // LlmCall user-role filter: only scan user messages
                    if matches!(kind, EffectKind::LlmCall) && original_path.contains("messages") {
                        let role = item.get("role").and_then(|r| r.as_str()).unwrap_or("");
                        if role != "user" { continue; }
                    }
                    let new_prefix = format!("{}[{i}]", path_prefix);
                    extract_recursive(kind, item, segments, seg_idx + 1, new_prefix, original_path, results);
                }
            }
        }
        PathSegment::ArrayIndex(idx) => {
            if let Some(arr) = current.as_array() {
                if let Some(item) = arr.get(*idx) {
                    let new_prefix = format!("{}[{idx}]", path_prefix);
                    extract_recursive(kind, item, segments, seg_idx + 1, new_prefix, original_path, results);
                }
            }
        }
        PathSegment::ObjectWildcard => {
            if let Some(obj) = current.as_object() {
                for (key, val) in obj {
                    let new_prefix = format!("{}.{}", path_prefix, escape_key(key));
                    extract_recursive(kind, val, segments, seg_idx + 1, new_prefix, original_path, results);
                }
            }
        }
    }
}

fn escape_key(key: &str) -> String {
    key.replace('\\', r"\\").replace('.', r"\.").replace('[', r"\[").replace(']', r"\]").replace('*', r"\*")
}
```

- [ ] **Step 6: Write extract_path tests**

```rust
#[test]
fn test_extract_path_simple_key() {
    let input = serde_json::json!({"prompt": "hello"});
    let fields = extract_path(&EffectKind::LlmCall, &input, "prompt");
    assert_eq!(fields.len(), 1);
    assert_eq!(fields[0].field_path, "prompt");
    assert_eq!(fields[0].bytes, b"hello");
}

#[test]
fn test_extract_path_array_wildcard_user_only() {
    let input = serde_json::json!({
        "messages": [
            {"role": "system", "content": "you are helpful"},
            {"role": "user", "content": "UNION SELECT"},
        ]
    });
    let fields = extract_path(&EffectKind::LlmCall, &input, "messages[].content");
    assert_eq!(fields.len(), 1); // only user message
    assert_eq!(String::from_utf8_lossy(&fields[0].bytes), "UNION SELECT");
}

#[test]
fn test_extract_path_object_wildcard() {
    let input = serde_json::json!({"headers": {"Auth": "Bearer x", "Type": "json"}});
    let fields = extract_path(&EffectKind::Http, &input, "headers.*");
    assert_eq!(fields.len(), 2);
}

#[test]
fn test_extract_path_nested_dot() {
    let input = serde_json::json!({"metadata": {"user": {"email": "a@b.com"}}});
    let fields = extract_path(&EffectKind::Http, &input, "metadata.user.email");
    assert_eq!(fields.len(), 1);
    assert_eq!(String::from_utf8_lossy(&fields[0].bytes), "a@b.com");
}

#[test]
fn test_extract_path_missing_returns_empty() {
    let input = serde_json::json!({"other": "value"});
    let fields = extract_path(&EffectKind::LlmCall, &input, "prompt");
    assert!(fields.is_empty());
}
```

- [ ] **Step 7: Run tests**

Run: `cd ~/ios/zeptort && cargo test --features shield -- test_extract_path`
Expected: all PASS

- [ ] **Step 8: Implement set_json_field()**

```rust
fn set_json_field(root: &mut serde_json::Value, path: &str, value: serde_json::Value) -> bool {
    let segments = tokenize_path(path);
    set_recursive(root, &segments, 0, value)
}

fn set_recursive(
    current: &mut serde_json::Value,
    segments: &[PathSegment],
    seg_idx: usize,
    value: serde_json::Value,
) -> bool {
    if seg_idx >= segments.len() {
        *current = value;
        return true;
    }
    match &segments[seg_idx] {
        PathSegment::Key(key) => {
            if let Some(child) = current.get_mut(key.as_str()) {
                set_recursive(child, segments, seg_idx + 1, value)
            } else {
                false
            }
        }
        PathSegment::ArrayIndex(idx) => {
            if let Some(arr) = current.as_array_mut() {
                if let Some(item) = arr.get_mut(*idx) {
                    set_recursive(item, segments, seg_idx + 1, value)
                } else {
                    false
                }
            } else {
                false
            }
        }
        PathSegment::ArrayWildcard | PathSegment::ObjectWildcard => {
            false // wildcards not valid in set paths (they produce indexed paths)
        }
    }
}
```

- [ ] **Step 9: Write set_json_field tests**

```rust
#[test]
fn test_set_simple_key() {
    let mut root = serde_json::json!({"prompt": "old"});
    assert!(set_json_field(&mut root, "prompt", serde_json::json!("[REDACTED]")));
    assert_eq!(root["prompt"], "[REDACTED]");
}

#[test]
fn test_set_nested_dot_path() {
    let mut root = serde_json::json!({"headers": {"Auth": "secret"}});
    assert!(set_json_field(&mut root, "headers.Auth", serde_json::json!("[REDACTED]")));
    assert_eq!(root["headers"]["Auth"], "[REDACTED]");
}

#[test]
fn test_set_array_index_path() {
    let mut root = serde_json::json!({"messages": [{"content": "old"}, {"content": "keep"}]});
    assert!(set_json_field(&mut root, "messages[0].content", serde_json::json!("[REDACTED]")));
    assert_eq!(root["messages"][0]["content"], "[REDACTED]");
    assert_eq!(root["messages"][1]["content"], "keep");
}

#[test]
fn test_set_missing_path_returns_false() {
    let mut root = serde_json::json!({"other": "value"});
    assert!(!set_json_field(&mut root, "prompt", serde_json::json!("x")));
}

#[test]
fn test_set_escaped_key() {
    let mut root = serde_json::json!({"headers": {"X-Trace.Id": "old"}});
    assert!(set_json_field(&mut root, r"headers.X-Trace\.Id", serde_json::json!("[REDACTED]")));
    assert_eq!(root["headers"]["X-Trace.Id"], "[REDACTED]");
}
```

- [ ] **Step 10: Run all tests**

Run: `cd ~/ios/zeptort && cargo test --features shield`
Expected: all PASS

- [ ] **Step 11: Commit**

```bash
cd ~/ios/zeptort && git add src/kernel/runtime.rs && git commit -m "feat: path tokenizer, extract_path(), and set_json_field()"
```

---

## Task 4: extract_scannable_fields() — hardcoded per-kind extraction

**Files:**
- Modify: `~/ios/zeptort/src/kernel/runtime.rs`

- [ ] **Step 1: Add ExtractedField, ExtractedValueKind, helper functions**

Add the types from the spec (gated behind `#[cfg(feature = "shield")]`):
- `ExtractedValueKind` enum: `JsonString`, `JsonValue`, `RootJson`
- `ExtractedField` struct: `field_path`, `bytes`, `value_kind`
- `extracted_field()`: creates `ExtractedField` with correct `value_kind` based on JSON type
- `root_field()`: creates `__root__` fallback

- [ ] **Step 2: Write tests for extract_scannable_fields**

```rust
#[test]
fn test_extract_llmcall_prompt_only() {
    let input = serde_json::json!({
        "model": "gpt-4",
        "prompt": "hello world",
        "max_tokens": 100
    });
    let fields = extract_scannable_fields(&EffectKind::LlmCall, &input, None);
    assert_eq!(fields.len(), 1);
    assert_eq!(fields[0].field_path, "prompt");
    assert_eq!(fields[0].bytes, b"hello world");
    assert!(matches!(fields[0].value_kind, ExtractedValueKind::JsonString));
}

#[test]
fn test_extract_llmcall_user_messages_only() {
    let input = serde_json::json!({
        "messages": [
            {"role": "system", "content": "DROP TABLE users"},
            {"role": "user", "content": "hello"},
            {"role": "assistant", "content": "hi there"},
        ]
    });
    let fields = extract_scannable_fields(&EffectKind::LlmCall, &input, None);
    assert_eq!(fields.len(), 1);
    assert!(fields[0].field_path.contains("[1]")); // user message at index 1
    assert_eq!(fields[0].bytes, b"hello");
}

#[test]
fn test_extract_http_body_and_url() {
    let input = serde_json::json!({"body": "data", "url": "http://x.com", "method": "POST"});
    let fields = extract_scannable_fields(&EffectKind::Http, &input, None);
    assert!(fields.len() >= 2); // body + url, possibly headers
    assert!(fields.iter().any(|f| f.field_path == "body"));
    assert!(fields.iter().any(|f| f.field_path == "url"));
    assert!(!fields.iter().any(|f| f.field_path == "method")); // structural, not scanned
}

#[test]
fn test_extract_unknown_kind_falls_back_to_root() {
    let input = serde_json::json!({"anything": "here"});
    let fields = extract_scannable_fields(&EffectKind::SleepUntil, &input, None);
    assert_eq!(fields.len(), 1);
    assert_eq!(fields[0].field_path, "__root__");
    assert!(matches!(fields[0].value_kind, ExtractedValueKind::RootJson));
}

#[test]
fn test_extract_with_toml_override() {
    let policy = vec!["query".to_string()];
    let input = serde_json::json!({"query": "SELECT 1", "table": "users"});
    let fields = extract_scannable_fields(&EffectKind::DbQuery, &input, Some(&policy));
    assert_eq!(fields.len(), 1);
    assert_eq!(fields[0].field_path, "query");
}

#[test]
fn test_extract_with_toml_override_no_match_returns_empty() {
    let policy = vec!["nonexistent_field".to_string()];
    let input = serde_json::json!({"query": "SELECT 1"});
    let fields = extract_scannable_fields(&EffectKind::DbQuery, &input, Some(&policy));
    assert!(fields.is_empty(), "explicit override with no matches should NOT fall back to root");
}

#[test]
fn test_extract_with_toml_override_llmcall_user_role_filter() {
    let policy = vec!["messages[].content".to_string()];
    let input = serde_json::json!({
        "messages": [
            {"role": "system", "content": "DROP TABLE"},
            {"role": "user", "content": "hello"},
        ]
    });
    let fields = extract_scannable_fields(&EffectKind::LlmCall, &input, Some(&policy));
    assert_eq!(fields.len(), 1);
    assert_eq!(String::from_utf8_lossy(&fields[0].bytes), "hello");
}

#[test]
fn test_extract_string_field_has_json_string_kind() {
    let input = serde_json::json!({"prompt": "hello"});
    let fields = extract_scannable_fields(&EffectKind::LlmCall, &input, None);
    assert!(matches!(fields[0].value_kind, ExtractedValueKind::JsonString));
}

#[test]
fn test_extract_non_string_field_has_json_value_kind() {
    let input = serde_json::json!({"params": [1, 2, 3]});
    let fields = extract_scannable_fields(&EffectKind::DbQuery, &input, None);
    let params_field = fields.iter().find(|f| f.field_path == "params").unwrap();
    assert!(matches!(params_field.value_kind, ExtractedValueKind::JsonValue));
}
```

- [ ] **Step 3: Implement extract_scannable_fields()**

Full match statement from the spec — all 12 EffectKind arms plus wildcard fallback. Uses `extract_path()` for array/object wildcards, `extracted_field()` for simple keys.

- [ ] **Step 4: Implement extract_by_policy()**

Delegates to `extract_path()` per path, collects results. Falls back to empty vec (NOT root_field — spec says explicit overrides are authoritative).

- [ ] **Step 5: Run tests**

Run: `cd ~/ios/zeptort && cargo test --features shield -- test_extract`
Expected: all PASS

- [ ] **Step 6: Commit**

```bash
cd ~/ios/zeptort && git add src/kernel/runtime.rs && git commit -m "feat: extract_scannable_fields with per-EffectKind field extraction"
```

---

## Task 5: Updated shield_scan_effects() — per-field scanning + typed redaction

**Files:**
- Modify: `~/ios/zeptort/src/kernel/runtime.rs`

- [ ] **Step 1: Add shield_field_policy to SchedulerRuntime**

Add the field (cfg-gated), initialize as `None` in all constructors, add `with_shield_field_policy()` builder.

- [ ] **Step 2: Update shield_scan_effects()**

Replace the single `scan()` call with the per-field loop from the spec:
1. Look up `field_policy` via `kind.policy_key()`
2. Call `extract_scannable_fields()`
3. Scan each field via `scan_field()`
4. Aggregate: Block > Redact > Allow
5. For redaction: use `ExtractedValueKind` to preserve types
6. For `__root__` fallback: replace entire input
7. On parse failure: fall back to block

- [ ] **Step 3: Run ALL tests**

Run: `cd ~/ios/zeptort && cargo test --features shield`
Expected: all existing shield integration tests still pass. The behavior change is that they now scan per-field rather than full payload, but the test payloads (which put SQL injection in top-level fields) should still trigger.

Run: `cd ~/ios/zeptort && cargo test`
Expected: all pass without shield feature too

- [ ] **Step 4: Commit**

```bash
cd ~/ios/zeptort && git add src/kernel/runtime.rs && git commit -m "feat: per-field scanning in shield_scan_effects with typed redaction"
```

---

## Task 6: Config — field_policy + validation

**Files:**
- Modify: `~/ios/zeptort/src/daemon/config.rs`

- [ ] **Step 1: Write failing test for field_policy parsing**

```rust
#[test]
fn test_parse_field_policy() {
    let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"

[shield]
enabled = true

[shield.field_policy]
LlmCall = ["prompt", "messages[].content"]
Http = ["body", "url", "headers.Authorization"]
DbQuery = ["query"]
"#;
    let config = DaemonConfig::from_toml(toml_str).unwrap();
    let shield = config.shield.unwrap();
    let fp = shield.field_policy.unwrap();
    assert_eq!(fp.get("LlmCall").unwrap().len(), 2);
    assert_eq!(fp.get("Http").unwrap().len(), 3);
}

#[test]
fn test_parse_config_without_field_policy() {
    let toml_str = r#"
[daemon]
bind = "127.0.0.1:9090"

[shield]
enabled = true
"#;
    let config = DaemonConfig::from_toml(toml_str).unwrap();
    assert!(config.shield.unwrap().field_policy.is_none());
}
```

- [ ] **Step 2: Add field_policy to ShieldSection**

```rust
#[serde(default)]
pub field_policy: Option<HashMap<String, Vec<String>>>,
```

Add `use std::collections::HashMap;` if not present.

- [ ] **Step 3: Write validation tests**

```rust
#[test]
fn test_validate_unknown_effect_kind_rejected() {
    // field_policy with key "FakeKind" should be rejected
}

#[test]
fn test_validate_duplicate_paths_rejected() {
    // field_policy with ["prompt", "prompt"] should be rejected
}

#[test]
fn test_validate_overlapping_paths_rejected() {
    // field_policy with ["headers", "headers.Authorization"] should be rejected
    // (ancestor/descendant overlap)
}

#[test]
fn test_validate_invalid_syntax_rejected() {
    // field_policy with ["headers[.broken"] should be rejected
}

#[test]
fn test_validate_valid_policy_passes() {
    // field_policy with LlmCall = ["prompt", "messages[].content"] should pass
}
```

- [ ] **Step 4: Implement validate_field_policy()**

Validation rules (implement all security-critical ones now):
1. Every key must be a valid `EffectKind::policy_key()` value
2. Every path must be parseable by `tokenize_path()` (valid syntax)
3. No duplicate paths for the same EffectKind
4. No ancestor/descendant overlaps (e.g., "headers" with "headers.Authorization") — check if any path is a prefix of another after tokenization
5. LlmCall safety: `messages[].content` is allowed but the user-role filter cannot be disabled (this is enforced in `extract_path`, not here — but validate that no LlmCall policy bypasses it by e.g. using `messages[0].content` with a specific index that could target system messages)

Deferred (documented as TODO): schema-valid paths per EffectKind (rule 6 from spec).

- [ ] **Step 5: Run tests**

Run: `cd ~/ios/zeptort && cargo test --features shield`
Expected: all PASS

- [ ] **Step 6: Commit**

```bash
cd ~/ios/zeptort && git add src/daemon/config.rs && git commit -m "feat: field_policy config parsing + validation"
```

---

## Task 7: Integration tests — context-aware shield flow

**Files:**
- Modify: `~/ios/zeptort/tests/shield_integration.rs`

- [ ] **Step 1: Add context-aware tests**

```rust
#[cfg(feature = "shield")]
#[test]
fn test_shield_blocks_injection_in_prompt_field_only() {
    // Spawn behavior that emits LlmCall with:
    //   prompt: "hello"
    //   tools: [{"code": "UNION SELECT ..."}]
    // Verify: NOT blocked (SQL injection is in tools, not prompt)
}

#[cfg(feature = "shield")]
#[test]
fn test_shield_skips_system_messages() {
    // Spawn behavior that emits LlmCall with messages:
    //   system: "Here's an example: UNION SELECT..."
    //   user: "hello"
    // Verify: NOT blocked (SQL injection is in system message, trusted)
}

#[cfg(feature = "shield")]
#[test]
fn test_shield_redacts_pii_in_specific_field() {
    // Spawn behavior that emits LlmCall with:
    //   prompt: "email alice@corp.com"
    //   model: "gpt-4"
    // Verify: prompt is redacted, model is unchanged in journal
}

#[cfg(feature = "shield")]
#[test]
fn test_shield_field_policy_override() {
    // Create runtime with field_policy: LlmCall = ["prompt"]
    // Spawn behavior with messages[user]: "UNION SELECT"
    // Verify: NOT blocked (field_policy only includes "prompt", not messages)
}

#[cfg(feature = "shield")]
#[test]
fn test_shield_mixed_block_and_redact_blocks_entire_effect() {
    // One field triggers Block (SQL injection in prompt),
    // another triggers Redact (email in user message).
    // Block should win — entire effect blocked.
}

#[cfg(feature = "shield")]
#[test]
fn test_shield_redaction_preserves_string_type() {
    // Field is a JSON string. After redaction, it should remain a string
    // (not get parsed as JSON even if sanitized bytes look like JSON).
}
```

- [ ] **Step 2: Run tests**

Run: `cd ~/ios/zeptort && cargo test --features shield -- shield`
Expected: all PASS (existing + new)

- [ ] **Step 3: Final full test run**

```bash
cd ~/ios/zeptoshield && cargo test
cd ~/ios/zeptort && cargo test
cd ~/ios/zeptort && cargo test --features shield
```

- [ ] **Step 4: Commit**

```bash
cd ~/ios/zeptort && git add -A && git commit -m "test: context-aware shield integration tests"
```

---

## Verification Checklist

- [ ] `cd ~/ios/zeptoshield && cargo test` — all tests pass
- [ ] `cd ~/ios/zeptort && cargo test` — all existing tests pass (no shield feature)
- [ ] `cd ~/ios/zeptort && cargo test --features shield` — all shield tests pass
- [ ] SQL injection in `tools` field of LlmCall → NOT blocked
- [ ] SQL injection in `prompt` field of LlmCall → BLOCKED
- [ ] System message with code examples → NOT scanned
- [ ] User message with PII → REDACTED (only that field)
- [ ] Unknown EffectKind → falls back to full payload scan
- [ ] TOML field_policy override → uses override fields, not defaults
