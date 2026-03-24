# Context-Aware Scanning Design

**Date:** 2026-03-24
**Status:** Approved
**Scope:** Per-field scanning in zeptoshield + runtime field extraction

## Motivation

The shield currently serializes the entire `EffectRequest.input` JSON and scans the full blob. This causes false positives when legitimate LLM prompts contain code examples, SQL tutorials, or template syntax in structural fields. Context-aware scanning extracts only untrusted fields per `EffectKind` and scans each independently.

## Design

### Approach: Caller-side field extraction

The runtime knows the `EffectKind` and which fields are user-controlled. It extracts those fields and scans each independently. The shield stays a pure byte scanner with no knowledge of effect schemas.

### Changes to zeptoshield

**1. Add `field_path` to Finding (`src/types.rs`):**

```rust
pub struct Finding {
    pub rule_name: String,
    pub category: Category,
    pub severity: Severity,
    pub action: Action,
    pub matched_text: String,
    pub byte_offset: usize,
    pub field_path: Option<String>,  // NEW
}
```

All existing code that constructs `Finding` sets `field_path: None`.

**2. Add `scan_field()` to `src/lib.rs`:**

```rust
/// Scan with field attribution. Calls scan() and stamps field_path on all findings.
pub fn scan_field(payload: &[u8], config: &ShieldConfig, field_path: &str) -> ScanResult {
    let mut result = scan(payload, config);
    for finding in &mut result.findings {
        finding.field_path = Some(field_path.to_string());
    }
    result
}
```

The core `scan()` function is unchanged.

### Changes to runtime.rs

**1. Field extraction function:**

```rust
fn extract_scannable_fields(
    kind: &EffectKind,
    input: &serde_json::Value,
    field_policy: Option<&Vec<String>>,
) -> Vec<(String, Vec<u8>)> {
    // If TOML override exists, use it
    if let Some(policy_fields) = field_policy {
        return extract_by_policy(kind, input, policy_fields);
    }

    // Hardcoded defaults per EffectKind
    match kind {
        EffectKind::LlmCall => {
            let mut fields = vec![];
            if let Some(p) = input.get("prompt") {
                fields.push(("prompt".into(), json_value_to_scannable_bytes(p)));
            }
            if let Some(msgs) = input.get("messages").and_then(|v| v.as_array()) {
                for (i, msg) in msgs.iter().enumerate() {
                    // Only scan user-role messages. System prompts and prior
                    // assistant outputs are trusted content — scanning them
                    // causes false positives on code examples, SQL tutorials, etc.
                    let role = msg.get("role").and_then(|r| r.as_str()).unwrap_or("");
                    if role == "user" {
                        if let Some(c) = msg.get("content") {
                            fields.push((format!("messages[{i}].content"), json_value_to_scannable_bytes(c)));
                        }
                    }
                }
            }
            // Fallback: if no recognized fields found, scan full input
            if fields.is_empty() {
                fields.push(("__root__".into(), serde_json::to_vec(input).unwrap_or_default()));
            }
            fields
        }
        EffectKind::Http => {
            let mut fields = vec![];
            for key in ["body", "url"] {
                if let Some(v) = input.get(key) {
                    fields.push((key.into(), json_value_to_scannable_bytes(v)));
                }
            }
            if let Some(headers) = input.get("headers").and_then(|v| v.as_object()) {
                for (k, v) in headers {
                    fields.push((format!("headers.{k}"), json_value_to_scannable_bytes(v)));
                }
            }
            if fields.is_empty() {
                fields.push(("__root__".into(), serde_json::to_vec(input).unwrap_or_default()));
            }
            fields
        }
        EffectKind::DbQuery | EffectKind::DbWrite => {
            let mut fields = vec![];
            for key in ["query", "params"] {
                if let Some(v) = input.get(key) {
                    fields.push((key.into(), json_value_to_scannable_bytes(v)));
                }
            }
            if fields.is_empty() {
                fields.push(("__root__".into(), serde_json::to_vec(input).unwrap_or_default()));
            }
            fields
        }
        EffectKind::CliExec | EffectKind::SandboxExec => {
            let mut fields = vec![];
            for key in ["command", "args"] {
                if let Some(v) = input.get(key) {
                    fields.push((key.into(), json_value_to_scannable_bytes(v)));
                }
            }
            if fields.is_empty() {
                fields.push(("__root__".into(), serde_json::to_vec(input).unwrap_or_default()));
            }
            fields
        }
        EffectKind::HumanApproval | EffectKind::HumanInput => {
            let mut fields = vec![];
            for key in ["description", "input"] {
                if let Some(v) = input.get(key) {
                    fields.push((key.into(), json_value_to_scannable_bytes(v)));
                }
            }
            if fields.is_empty() {
                fields.push(("__root__".into(), serde_json::to_vec(input).unwrap_or_default()));
            }
            fields
        }
        EffectKind::ObjectPut => {
            // Actual reactor schema: data_base64 (base64-encoded bytes),
            // media_type (string), optional ttl_ms (integer).
            // data_base64 is the user-controlled content.
            let mut fields = vec![];
            if let Some(v) = input.get("data_base64") {
                fields.push(("data_base64".into(), json_value_to_scannable_bytes(v)));
            }
            if fields.is_empty() {
                fields.push(("__root__".into(), serde_json::to_vec(input).unwrap_or_default()));
            }
            fields
        }
        EffectKind::VectorSearch => {
            let mut fields = vec![];
            if let Some(v) = input.get("query") {
                fields.push(("query".into(), json_value_to_scannable_bytes(v)));
            }
            if fields.is_empty() {
                fields.push(("__root__".into(), serde_json::to_vec(input).unwrap_or_default()));
            }
            fields
        }
        EffectKind::BrowserAutomation => {
            let mut fields = vec![];
            for key in ["url", "selector", "input_text", "javascript"] {
                if let Some(v) = input.get(key) {
                    fields.push((key.into(), json_value_to_scannable_bytes(v)));
                }
            }
            if fields.is_empty() {
                fields.push(("__root__".into(), serde_json::to_vec(input).unwrap_or_default()));
            }
            fields
        }
        EffectKind::PublishEvent => {
            let mut fields = vec![];
            for key in ["payload", "data", "body"] {
                if let Some(v) = input.get(key) {
                    fields.push((key.into(), json_value_to_scannable_bytes(v)));
                }
            }
            if fields.is_empty() {
                fields.push(("__root__".into(), serde_json::to_vec(input).unwrap_or_default()));
            }
            fields
        }
        // SleepUntil, ObjectFetch, ObjectDelete, Spawn: structural/internal,
        // full payload scan is appropriate. Custom(String): must remain wildcard.
        _ => vec![("__root__".into(), serde_json::to_vec(input).unwrap_or_default())],
    }
}

/// Extract string content from a JSON value for scanning.
/// Strings are returned as-is. Other types are serialized.
fn json_value_to_scannable_bytes(value: &serde_json::Value) -> Vec<u8> {
    match value {
        serde_json::Value::String(s) => s.as_bytes().to_vec(),
        other => serde_json::to_vec(other).unwrap_or_default(),
    }
}

/// Extract fields by TOML-configured policy paths.
/// Supports simple keys ("prompt") and array wildcards ("messages[].content").
///
/// Important: overrides preserve effect-specific safety semantics where needed.
/// For LlmCall, "messages[].content" still means user-role messages only.
fn extract_by_policy(
    kind: &EffectKind,
    input: &serde_json::Value,
    paths: &[String],
) -> Vec<(String, Vec<u8>)> {
    let mut fields = vec![];
    for path in paths {
        if path.contains("[]") {
            // Array wildcard: "messages[].content" → iterate array, extract field
            let parts: Vec<&str> = path.splitn(2, "[].").collect();
            if parts.len() == 2 {
                if let Some(arr) = input.get(parts[0]).and_then(|v| v.as_array()) {
                    for (i, item) in arr.iter().enumerate() {
                        if matches!(kind, EffectKind::LlmCall) && path == "messages[].content" {
                            let role = item.get("role").and_then(|r| r.as_str()).unwrap_or("");
                            if role != "user" {
                                continue;
                            }
                        }
                        if let Some(v) = item.get(parts[1]) {
                            fields.push((format!("{}[{i}].{}", parts[0], parts[1]), json_value_to_scannable_bytes(v)));
                        }
                    }
                }
            }
        } else if let Some(v) = input.get(path.as_str()) {
            fields.push((path.clone(), json_value_to_scannable_bytes(v)));
        }
    }
    if fields.is_empty() {
        fields.push(("__root__".into(), serde_json::to_vec(input).unwrap_or_default()));
    }
    fields
}
```

**2. Updated shield_scan_effects():**

The scanning loop changes from scanning the full serialized payload to scanning per-field:

```rust
// Instead of:
let payload_bytes = serde_json::to_vec(&effects[i].1.input).unwrap_or_default();
let result = zeptoshield::scan(&payload_bytes, shield);

// Now:
// Use EffectKind::policy_key() for stable string lookup (not Debug format).
// policy_key() returns: "LlmCall", "Http", "DbQuery", etc.
// For Custom(s), returns "Custom" (TOML cannot target specific custom variants).
let field_policy = self.shield_field_policy.as_ref()
    .and_then(|fp| fp.get(effects[i].1.kind.policy_key()));
let fields = extract_scannable_fields(&effects[i].1.kind, &effects[i].1.input, field_policy.map(|v| v.as_ref()));

let mut all_findings = vec![];
let mut has_block = false;
let mut redact_fields: Vec<(String, Vec<u8>)> = vec![];  // (field_path, sanitized_bytes)

for (field_path, field_bytes) in &fields {
    let result = zeptoshield::scan_field(field_bytes, shield, field_path);
    match &result.decision {
        Decision::Deny(_) => has_block = true,
        Decision::Redacted(sanitized) => {
            redact_fields.push((field_path.clone(), sanitized.clone()));
        }
        Decision::Allow => {}
    }
    all_findings.extend(result.findings);
}

self.metrics.inc("shield.scanned");

if has_block {
    // Block: remove from effects
    self.metrics.inc("shield.blocked");
    let (pid, req) = effects.remove(i);
    blocked.entry(pid).or_default().push(req);
} else if !redact_fields.is_empty() {
    // Redact: replace only the matched fields in the original JSON
    let mut input = effects[i].1.input.clone();
    let mut redact_failed = false;
    for (field_path, sanitized) in &redact_fields {
        if field_path == "__root__" {
            // Fallback path: the entire payload was scanned as one blob.
            // Replace the entire input, not a nested field.
            if let Ok(sanitized_value) = serde_json::from_slice::<serde_json::Value>(sanitized) {
                input = sanitized_value;
            } else {
                redact_failed = true;
                break;
            }
        } else if let Ok(sanitized_value) = serde_json::from_slice::<serde_json::Value>(sanitized) {
            set_json_field(&mut input, field_path, sanitized_value);
        } else if let Ok(s) = String::from_utf8(sanitized.clone()) {
            set_json_field(&mut input, field_path, serde_json::Value::String(s));
        } else {
            // Both parsing attempts failed (binary content) — block the effect
            // to maintain parity with current behavior
            redact_failed = true;
            break;
        }
    }
    if redact_failed {
        self.metrics.inc("shield.blocked");
        let (pid, req) = effects.remove(i);
        blocked.entry(pid).or_default().push(req);
    } else {
        effects[i].1.input = input;
        self.metrics.inc("shield.redacted");
        i += 1;
    }
} else {
    i += 1;
}
```

**3. Targeted field redaction helper:**

```rust
/// Set a value at a field path in a JSON object.
/// Supports: simple keys ("prompt"), dot-paths ("headers.Authorization"),
/// and indexed array paths ("messages[0].content").
/// Known limitation: deeply nested array paths (e.g., "a[0].b[1].c") are not supported.
fn set_json_field(root: &mut serde_json::Value, path: &str, value: serde_json::Value) {
    if let Some(bracket_pos) = path.find('[') {
        // Array indexed path: "messages[0].content"
        let array_key = &path[..bracket_pos];
        let rest = &path[bracket_pos..];
        if let Some(close) = rest.find(']') {
            if let Ok(idx) = rest[1..close].parse::<usize>() {
                let after = &rest[close+1..];
                let field = after.trim_start_matches('.');
                if !field.is_empty() {
                    if let Some(arr) = root.get_mut(array_key).and_then(|v| v.as_array_mut()) {
                        if let Some(item) = arr.get_mut(idx) {
                            if let Some(obj) = item.as_object_mut() {
                                obj.insert(field.to_string(), value);
                            }
                        }
                    }
                }
            }
        }
    } else if path.contains('.') {
        // Dot-path: "headers.Authorization" → root["headers"]["Authorization"]
        let parts: Vec<&str> = path.splitn(2, '.').collect();
        if parts.len() == 2 {
            if let Some(inner) = root.get_mut(parts[0]).and_then(|v| v.as_object_mut()) {
                inner.insert(parts[1].to_string(), value);
            }
        }
    } else if let Some(obj) = root.as_object_mut() {
        // Simple key: "prompt"
        obj.insert(path.to_string(), value);
    }
}
```

### TOML config

```toml
[shield]
enabled = true
use_defaults = true

[shield.field_policy]
LlmCall = ["prompt", "messages[].content"]
Http = ["body", "url"]
DbQuery = ["query"]
```

New field on `ShieldSection`:

```rust
#[derive(Debug, Deserialize, Clone, PartialEq)]
pub struct ShieldSection {
    pub enabled: bool,
    pub use_defaults: bool,
    pub rules: Vec<ShieldRuleConfig>,
    #[serde(default)]
    pub field_policy: Option<HashMap<String, Vec<String>>>,  // NEW
}
```

### Default field policies (hardcoded)

| EffectKind | Scanned fields |
|---|---|
| `LlmCall` | `prompt`, `messages[].content` (user role only) |
| `Http` | `body`, `url`, `headers.*` |
| `DbQuery` / `DbWrite` | `query`, `params` |
| `CliExec` / `SandboxExec` | `command`, `args` |
| `HumanApproval` / `HumanInput` | `description`, `input` |
| `ObjectPut` | `data_base64` |
| `VectorSearch` | `query` |
| `BrowserAutomation` | `url`, `selector`, `input_text`, `javascript` |
| `PublishEvent` | `payload`, `data`, `body` |
| `SleepUntil`, `ObjectFetch`, `ObjectDelete`, `Spawn`, `Custom` | Full payload (fallback) |

### What this fixes

Before: `{"model": "gpt-4", "prompt": "hello", "tools": [{"code": "SELECT * FROM users UNION SELECT ..."}]}` → BLOCKED (SQL injection found in tools definition)

After: Only `prompt` is scanned → ALLOWED (the SQL example in tools is structural, not user input)

### Testing

**zeptoshield (2 new tests):**
- `scan_field()` stamps field_path on findings
- `scan()` leaves field_path as None (backward compat)

**runtime (7 new tests):**
- `extract_scannable_fields` returns correct fields for LlmCall
- `extract_scannable_fields` returns correct fields for Http
- `extract_scannable_fields` falls back to full payload for unknown kind using `__root__`
- Shield blocks injection in `prompt` field only
- Shield allows injection in non-scanned field (e.g., `tools`)
- TOML field_policy override works
- TOML `LlmCall = ["messages[].content"]` still scans user-role messages only
- Redaction targets only the matched field, rest of JSON unchanged

### SchedulerRuntime struct changes

Add `shield_field_policy` field and `policy_key()` method:

```rust
pub struct SchedulerRuntime {
    // ... existing fields ...
    #[cfg(feature = "shield")]
    shield: Option<zeptoshield::ShieldConfig>,
    #[cfg(feature = "shield")]
    shield_field_policy: Option<HashMap<String, Vec<String>>>,  // NEW
}
```

Populated from `ShieldSection.field_policy` during runtime construction in `daemon.rs`. Builder method:

```rust
pub fn with_shield_field_policy(mut self, policy: HashMap<String, Vec<String>>) -> Self {
    self.shield_field_policy = Some(policy);
    self
}
```

Add `policy_key()` to `EffectKind` in `src/core/effect.rs`:

```rust
impl EffectKind {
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
}
```

### Known limitations

- Deeply nested array paths (e.g., `a[0].b[1].c`) are not supported in `set_json_field()`
- TOML `field_policy` does not support `*` wildcards — only `[]` for array iteration
- Malformed policy paths (e.g., `messages[]content` missing dot) are silently skipped
- `Custom(String)` variants cannot be individually targeted in TOML field_policy

### Files touched

| File | Change |
|---|---|
| `~/ios/zeptoshield/src/types.rs` | Add `field_path: Option<String>` to `Finding` |
| `~/ios/zeptoshield/src/lib.rs` | Add `scan_field()` |
| `~/ios/zeptoshield/src/scanner.rs` | Set `field_path: None` in finding construction |
| `~/ios/zeptort/src/core/effect.rs` | Add `policy_key()` to `EffectKind` |
| `~/ios/zeptort/src/kernel/runtime.rs` | Add `shield_field_policy` field, `extract_scannable_fields()`, `json_value_to_scannable_bytes()`, `extract_by_policy()`, `set_json_field()`, updated `shield_scan_effects()`, updated constructors |
| `~/ios/zeptort/src/daemon/config.rs` | Add `field_policy` to `ShieldSection` |
