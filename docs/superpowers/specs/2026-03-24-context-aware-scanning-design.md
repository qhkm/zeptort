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
    /// Byte offset within the scanned field payload.
    /// When `field_path` is `None` (legacy full-payload scan), this is relative
    /// to the full payload. When `field_path` is `Some(_)`, it is relative to
    /// that extracted field's bytes.
    pub byte_offset: usize,
    pub field_path: Option<String>,  // NEW
}
```

All existing code that constructs `Finding` sets `field_path: None`.
Consumers must interpret `byte_offset` relative to `field_path` when present.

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
enum ExtractedValueKind {
    /// A JSON string field was extracted as raw UTF-8 bytes.
    JsonString,
    /// A non-string JSON subtree was extracted as serialized JSON.
    JsonValue,
    /// The full payload was extracted; replacement must target the root.
    RootJson,
}

struct ExtractedField {
    field_path: String,
    bytes: Vec<u8>,
    value_kind: ExtractedValueKind,
}

fn extract_scannable_fields(
    kind: &EffectKind,
    input: &serde_json::Value,
    field_policy: Option<&Vec<String>>,
) -> Vec<ExtractedField> {
    if let Some(policy_fields) = field_policy {
        // Explicit override is authoritative. We validate policy syntax and
        // overlap rules at config load, so runtime extraction does not fall
        // back to full-payload scanning if an override matches nothing.
        return extract_by_policy(kind, input, policy_fields);
    }

    match kind {
        EffectKind::LlmCall => {
            let mut fields = vec![];
            if let Some(p) = input.get("prompt") {
                fields.push(extracted_field("prompt", p));
            }
            fields.extend(extract_path(kind, input, "messages[].content"));
            if fields.is_empty() {
                fields.push(root_field(input));
            }
            fields
        }
        EffectKind::Http => {
            let mut fields = vec![];
            for key in ["body", "url"] {
                if let Some(v) = input.get(key) {
                    fields.push(extracted_field(key, v));
                }
            }
            fields.extend(extract_path(kind, input, "headers.*"));
            if fields.is_empty() {
                fields.push(root_field(input));
            }
            fields
        }
        EffectKind::DbQuery | EffectKind::DbWrite => {
            let mut fields = vec![];
            for key in ["query", "params"] {
                if let Some(v) = input.get(key) {
                    fields.push(extracted_field(key, v));
                }
            }
            if fields.is_empty() {
                fields.push(root_field(input));
            }
            fields
        }
        EffectKind::CliExec | EffectKind::SandboxExec => {
            let mut fields = vec![];
            for key in ["command", "args"] {
                if let Some(v) = input.get(key) {
                    fields.push(extracted_field(key, v));
                }
            }
            if fields.is_empty() {
                fields.push(root_field(input));
            }
            fields
        }
        EffectKind::HumanApproval | EffectKind::HumanInput => {
            let mut fields = vec![];
            for key in ["description", "input"] {
                if let Some(v) = input.get(key) {
                    fields.push(extracted_field(key, v));
                }
            }
            if fields.is_empty() {
                fields.push(root_field(input));
            }
            fields
        }
        EffectKind::ObjectPut => {
            let mut fields = vec![];
            if let Some(v) = input.get("data_base64") {
                fields.push(extracted_field("data_base64", v));
            }
            if fields.is_empty() {
                fields.push(root_field(input));
            }
            fields
        }
        EffectKind::VectorSearch => {
            let mut fields = vec![];
            if let Some(v) = input.get("query") {
                fields.push(extracted_field("query", v));
            }
            if fields.is_empty() {
                fields.push(root_field(input));
            }
            fields
        }
        EffectKind::BrowserAutomation => {
            let mut fields = vec![];
            for key in ["url", "selector", "input_text", "javascript"] {
                if let Some(v) = input.get(key) {
                    fields.push(extracted_field(key, v));
                }
            }
            if fields.is_empty() {
                fields.push(root_field(input));
            }
            fields
        }
        EffectKind::PublishEvent => {
            let mut fields = vec![];
            for key in ["payload", "data", "body"] {
                if let Some(v) = input.get(key) {
                    fields.push(extracted_field(key, v));
                }
            }
            if fields.is_empty() {
                fields.push(root_field(input));
            }
            fields
        }
        _ => vec![root_field(input)],
    }
}

fn extracted_field(path: impl Into<String>, value: &serde_json::Value) -> ExtractedField {
    match value {
        serde_json::Value::String(s) => ExtractedField {
            field_path: path.into(),
            bytes: s.as_bytes().to_vec(),
            value_kind: ExtractedValueKind::JsonString,
        },
        other => ExtractedField {
            field_path: path.into(),
            bytes: serde_json::to_vec(other).unwrap_or_default(),
            value_kind: ExtractedValueKind::JsonValue,
        },
    }
}

fn root_field(input: &serde_json::Value) -> ExtractedField {
    ExtractedField {
        field_path: "__root__".into(),
        bytes: serde_json::to_vec(input).unwrap_or_default(),
        value_kind: ExtractedValueKind::RootJson,
    }
}

/// Extract fields by TOML-configured policy paths.
/// Supports nested object paths ("headers.Authorization", "metadata.user.email"),
/// array wildcards ("messages[].content"), and object wildcards at the final
/// segment ("headers.*").
///
/// Important: overrides preserve effect-specific safety semantics where needed.
/// For LlmCall, "messages[].content" still means user-role messages only.
///
/// Escaping:
/// - `\.` = literal dot in an object key
/// - `\[` / `\]` = literal bracket in an object key
/// - `\\` = literal backslash
/// - `\*` = literal asterisk in an object key
fn extract_by_policy(
    kind: &EffectKind,
    input: &serde_json::Value,
    paths: &[String],
) -> Vec<ExtractedField> {
    let mut fields = vec![];
    for path in paths {
        fields.extend(extract_path(kind, input, path));
    }
    fields
}

/// Resolve a policy path into extracted fields.
/// Grammar:
/// - object segment: "headers"
/// - nested path: "metadata.user.email"
/// - array wildcard: "messages[]"
/// - object wildcard (final segment only): "headers.*"
/// - escaped literal separators: "headers.X-Trace\\.Id"
///
/// Canonical emitted paths:
/// - `ExtractedField.field_path` MUST use this same escaping scheme.
/// - Any object key containing `.`, `[`, `]`, `*`, or `\` is emitted escaped.
/// - Example: wildcard extraction of header key `X-Trace.Id` emits
///   `headers.X-Trace\.Id`, so redaction write-back is unambiguous.
fn extract_path(kind: &EffectKind, input: &serde_json::Value, path: &str) -> Vec<ExtractedField> {
    // Pseudocode:
    // 1. Tokenize by unescaped dots, preserving [] suffix, a final * segment,
    //    and escaped literals in key names.
    // 2. Walk nested objects and arrays, emitting one ExtractedField per leaf.
    // 3. Re-encode emitted field paths in canonical escaped form.
    // 4. For LlmCall + messages[].content, skip non-user-role items.
    // 5. Materialize each leaf via extracted_field().
    unimplemented!()
}

/// Validate TOML-configured field policies at daemon startup.
///
/// Rules:
/// - every map key must be a valid `EffectKind::policy_key()` value
/// - every path must match the supported grammar
/// - no duplicate paths for the same EffectKind
/// - no ancestor/descendant overlaps for the same EffectKind
///   (e.g., "headers" with "headers.Authorization",
///    or "headers.*" with "headers.Authorization")
/// - escaping must be syntactically valid
/// - every path must be valid for that EffectKind's supported input schema
/// - effect-specific safety semantics remain valid
///   (for example, `LlmCall` `messages[].content` is allowed,
///    but policies cannot disable the user-role filter)
fn validate_field_policy(policy: &HashMap<String, Vec<String>>) -> Result<(), String> {
    unimplemented!()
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
let mut redact_fields: Vec<(&ExtractedField, Vec<u8>)> = vec![];  // (field metadata, sanitized bytes)

for field in &fields {
    let result = zeptoshield::scan_field(&field.bytes, shield, &field.field_path);
    match &result.decision {
        Decision::Deny(_) => has_block = true,
        Decision::Redacted(sanitized) => {
            redact_fields.push((field, sanitized.clone()));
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
    for (field, sanitized) in &redact_fields {
        if field.field_path == "__root__" {
            // Fallback path: the entire payload was scanned as one blob.
            // Replace the entire input, not a nested field.
            if let Ok(sanitized_value) = serde_json::from_slice::<serde_json::Value>(sanitized) {
                input = sanitized_value;
            } else {
                redact_failed = true;
                break;
            }
        } else {
            // Preserve the original field type. Never infer type from sanitized bytes.
            let replacement = match field.value_kind {
                ExtractedValueKind::JsonString => {
                    match String::from_utf8(sanitized.clone()) {
                        Ok(s) => serde_json::Value::String(s),
                        Err(_) => {
                            redact_failed = true;
                            break;
                        }
                    }
                }
                ExtractedValueKind::JsonValue => {
                    match serde_json::from_slice::<serde_json::Value>(sanitized) {
                        Ok(v) => v,
                        Err(_) => {
                            redact_failed = true;
                            break;
                        }
                    }
                }
                ExtractedValueKind::RootJson => unreachable!("handled above"),
            };
            if !set_json_field(&mut input, &field.field_path, replacement) {
                redact_failed = true;
                break;
            }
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
/// Supports nested dot-paths ("headers.Authorization", "metadata.user.email")
/// and indexed array paths at any depth ("messages[0].content", "a[0].b[1].c").
/// Object-key escapes match `extract_path()`:
/// `\.` for literal dots, `\[` / `\]` for literal brackets,
/// `\\` for literal backslash, and `\*` for literal asterisk.
/// Returns false if the path cannot be resolved on the existing JSON shape.
fn set_json_field(root: &mut serde_json::Value, path: &str, value: serde_json::Value) -> bool {
    // Pseudocode:
    // 1. Tokenize the path into object keys and array indexes, honoring escapes.
    // 2. Walk the existing tree without creating missing containers.
    // 3. Replace the leaf node and return true.
    // 4. Return false if any segment is missing or has the wrong container type.
    unimplemented!()
}
```

### TOML config

```toml
[shield]
enabled = true
use_defaults = true

[shield.field_policy]
LlmCall = ["prompt", "messages[].content"]
Http = ["body", "url", "headers.Authorization"]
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

`DaemonConfig::validate()` also validates `shield.field_policy`:
- unknown EffectKind keys reject config load
- invalid path syntax rejects config load
- duplicate paths reject config load
- overlapping ancestor/descendant paths reject config load
- invalid escape sequences reject config load
- schema-invalid paths reject config load (for example, `Http = ["bodyy"]`)
- explicit overrides are authoritative and do not fall back to root scanning at runtime

### Default field policies (hardcoded)

| EffectKind | Scanned fields |
|---|---|
| `LlmCall` | `prompt`, `messages[].content` (user role only) |
| `Http` | `body`, `url`, `headers.*` or specific nested paths like `headers.Authorization` |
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

**runtime (16 new tests):**
- `extract_scannable_fields` returns correct fields for LlmCall
- `extract_scannable_fields` returns correct fields for Http
- `extract_scannable_fields` falls back to full payload for unknown kind using `__root__`
- Shield blocks injection in `prompt` field only
- Shield allows injection in non-scanned field (e.g., `tools`)
- TOML field_policy override works
- TOML `LlmCall = ["messages[].content"]` still scans user-role messages only
- TOML `Http = ["headers.Authorization"]` extracts only that nested field
- Explicit field_policy override with no runtime matches does not fall back to root scanning
- Redaction preserves string fields as strings even when sanitized bytes are valid JSON
- `set_json_field()` updates nested dot/array paths and fails closed on shape mismatch
- Redaction targets only the matched field, rest of JSON unchanged
- Unknown `shield.field_policy` EffectKind keys are rejected during config validation
- Invalid field_policy syntax is rejected during config validation
- Escaped object keys like `headers.X-Trace\.Id` round-trip through extract/write-back
- Overlapping field_policy paths are rejected during config validation
- Schema-invalid field_policy paths are rejected during config validation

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

- TOML `field_policy` supports object wildcards only at the final segment (`headers.*`)
- `Custom(String)` variants cannot be individually targeted in TOML field_policy

### Files touched

| File | Change |
|---|---|
| `~/ios/zeptoshield/src/types.rs` | Add `field_path: Option<String>` to `Finding` |
| `~/ios/zeptoshield/src/lib.rs` | Add `scan_field()` |
| `~/ios/zeptoshield/src/scanner.rs` | Set `field_path: None` in finding construction |
| `~/ios/zeptort/src/core/effect.rs` | Add `policy_key()` to `EffectKind` |
| `~/ios/zeptort/src/kernel/runtime.rs` | Add `shield_field_policy` field, `ExtractedField`/`ExtractedValueKind`, `extract_scannable_fields()`, `extract_by_policy()`, `extract_path()`, `set_json_field()`, updated `shield_scan_effects()`, updated constructors |
| `~/ios/zeptort/src/daemon/config.rs` | Add `field_policy` to `ShieldSection`, plus `field_policy` validation in `DaemonConfig::validate()` |
