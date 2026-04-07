//! Field policy validation for context-aware shield scanning.
//!
//! Operators can override the shield's default per-`EffectKind` field extraction via a
//! TOML `[shield.field_policy]` block. This module parses those paths, enforces the
//! path grammar (`key.nested`, `messages[].content`, `headers.*`), and rejects
//! misconfigurations at config load time rather than silently at scan time.
//!
//! Validation rules:
//! - Keys must correspond to a known `EffectKind`.
//! - Paths must parse as a sequence of key / array-wildcard (`[]`) / object-wildcard (`*`)
//!   segments. Malformed brackets like `messages[abc].content` are rejected explicitly
//!   here, even though `runtime::tokenize_path` would silently drop them.
//! - Every path must match the schema of its `EffectKind` (e.g. `LlmCall` only accepts
//!   `prompt` or `messages[].content`).
//! - No duplicate or ancestor/descendant overlapping paths within the same effect kind.
//!
//! The module is `pub(crate)` — it is an internal validation concern, not a public API.

use std::collections::HashMap;

#[derive(Debug, Clone, PartialEq, Eq)]
enum FieldPolicyPathSegment {
    Key(String),
    ArrayWildcard,
    ObjectWildcard,
}

const VALID_EFFECT_KINDS: &[&str] = &[
    "LlmCall",
    "Http",
    "DbQuery",
    "DbWrite",
    "CliExec",
    "SandboxExec",
    "BrowserAutomation",
    "PublishEvent",
    "HumanApproval",
    "HumanInput",
    "SleepUntil",
    "Spawn",
    "ObjectFetch",
    "ObjectPut",
    "ObjectDelete",
    "VectorSearch",
    "Custom",
];

fn parse_field_policy_path(path: &str) -> Result<Vec<FieldPolicyPathSegment>, String> {
    if path.is_empty() {
        return Err("path cannot be empty".into());
    }

    let mut segments = vec![];
    let mut key = String::new();
    let mut chars = path.chars().peekable();

    while let Some(ch) = chars.next() {
        match ch {
            '\\' => match chars.next() {
                Some(next @ ('.' | '[' | ']' | '*' | '\\')) => key.push(next),
                Some(other) => {
                    return Err(format!(
                        "invalid escape '\\{other}' (only \\\\. \\\\[ \\\\] \\\\* and \\\\\\\\ are allowed)"
                    ));
                }
                None => return Err("trailing escape".into()),
            },
            '.' => {
                if key.is_empty() {
                    return Err("empty path segment".into());
                }
                segments.push(FieldPolicyPathSegment::Key(std::mem::take(&mut key)));
                if chars.peek().is_none() {
                    return Err("path cannot end with '.'".into());
                }
            }
            '[' => {
                if key.is_empty() {
                    return Err("array wildcard must follow a key".into());
                }
                if chars.next() != Some(']') {
                    return Err("only [] array wildcards are supported".into());
                }
                segments.push(FieldPolicyPathSegment::Key(std::mem::take(&mut key)));
                segments.push(FieldPolicyPathSegment::ArrayWildcard);
                if chars.peek() == Some(&'.') {
                    chars.next();
                    if chars.peek().is_none() {
                        return Err("path cannot end with '.'".into());
                    }
                }
            }
            ']' => return Err("unescaped ']' is not allowed".into()),
            '*' => {
                if !key.is_empty() {
                    return Err(
                        "'*' must be the entire final segment; escape literal '*' as \\*".into(),
                    );
                }
                if segments.is_empty() {
                    return Err("object wildcard requires a parent object path".into());
                }
                if chars.peek().is_some() {
                    return Err("object wildcard is only supported as the final segment".into());
                }
                segments.push(FieldPolicyPathSegment::ObjectWildcard);
            }
            _ => key.push(ch),
        }
    }

    if !key.is_empty() {
        segments.push(FieldPolicyPathSegment::Key(key));
    }

    if segments.is_empty() {
        return Err("path cannot be empty".into());
    }

    Ok(segments)
}

fn field_policy_paths_overlap(
    left: &[FieldPolicyPathSegment],
    right: &[FieldPolicyPathSegment],
) -> bool {
    let shared_len = left.len().min(right.len());
    for idx in 0..shared_len {
        if !field_policy_segments_overlap(&left[idx], &right[idx]) {
            return false;
        }
    }
    true
}

fn field_policy_segments_overlap(
    left: &FieldPolicyPathSegment,
    right: &FieldPolicyPathSegment,
) -> bool {
    match (left, right) {
        (FieldPolicyPathSegment::Key(a), FieldPolicyPathSegment::Key(b)) => a == b,
        (FieldPolicyPathSegment::ArrayWildcard, FieldPolicyPathSegment::ArrayWildcard) => true,
        (FieldPolicyPathSegment::ObjectWildcard, FieldPolicyPathSegment::ObjectWildcard) => true,
        (FieldPolicyPathSegment::ObjectWildcard, FieldPolicyPathSegment::Key(_))
        | (FieldPolicyPathSegment::Key(_), FieldPolicyPathSegment::ObjectWildcard) => true,
        _ => false,
    }
}

fn field_policy_matches_root(
    path: &[FieldPolicyPathSegment],
    root: &str,
    allow_descendants: bool,
) -> bool {
    matches!(path.first(), Some(FieldPolicyPathSegment::Key(key)) if key == root)
        && (allow_descendants || path.len() == 1)
}

fn field_policy_path_valid_for_effect(kind: &str, path: &[FieldPolicyPathSegment]) -> bool {
    use FieldPolicyPathSegment::{ArrayWildcard, Key};

    match kind {
        "LlmCall" => {
            matches!(path, [Key(key)] if key == "prompt")
                || matches!(path, [Key(messages), ArrayWildcard, Key(content)]
                    if messages == "messages" && content == "content")
        }
        "Http" => {
            field_policy_matches_root(path, "body", true)
                || field_policy_matches_root(path, "url", false)
                || field_policy_matches_root(path, "headers", true)
        }
        "DbQuery" | "DbWrite" => {
            field_policy_matches_root(path, "query", false)
                || field_policy_matches_root(path, "params", true)
        }
        "CliExec" | "SandboxExec" => {
            field_policy_matches_root(path, "command", false)
                || field_policy_matches_root(path, "args", true)
        }
        "HumanApproval" | "HumanInput" => {
            field_policy_matches_root(path, "description", false)
                || field_policy_matches_root(path, "input", true)
        }
        "ObjectPut" => field_policy_matches_root(path, "data_base64", false),
        "VectorSearch" => field_policy_matches_root(path, "query", false),
        "BrowserAutomation" => {
            field_policy_matches_root(path, "url", false)
                || field_policy_matches_root(path, "selector", false)
                || field_policy_matches_root(path, "input_text", false)
                || field_policy_matches_root(path, "javascript", false)
        }
        "PublishEvent" => {
            field_policy_matches_root(path, "payload", true)
                || field_policy_matches_root(path, "data", true)
                || field_policy_matches_root(path, "body", true)
        }
        // These effect kinds have no user-controlled scannable fields:
        //   - SleepUntil, Spawn: no input payload at all
        //   - ObjectFetch, ObjectDelete: reference-only (key/id), no data to scan
        //   - Custom: schema is unknown to the runtime, so no path can be validated
        "SleepUntil" | "Spawn" | "ObjectFetch" | "ObjectDelete" | "Custom" => false,
        _ => false,
    }
}

pub(crate) fn validate_field_policy(fp: &HashMap<String, Vec<String>>) -> Result<(), String> {
    for (kind, paths) in fp {
        if !VALID_EFFECT_KINDS.contains(&kind.as_str()) {
            return Err(format!(
                "field_policy: unknown effect kind '{}'. Valid kinds: {}",
                kind,
                VALID_EFFECT_KINDS.join(", ")
            ));
        }

        let mut seen = std::collections::HashSet::new();
        for path in paths {
            if !seen.insert(path.as_str()) {
                return Err(format!(
                    "field_policy: duplicate path '{}' for effect kind '{}'",
                    path, kind
                ));
            }
        }

        let parsed_paths: Vec<Vec<FieldPolicyPathSegment>> = paths
            .iter()
            .map(|path| {
                parse_field_policy_path(path).map_err(|err| {
                    format!(
                        "field_policy: invalid path '{}' for effect kind '{}': {}",
                        path, kind, err
                    )
                })
            })
            .collect::<Result<_, _>>()?;

        for (path, parsed_path) in paths.iter().zip(parsed_paths.iter()) {
            if !field_policy_path_valid_for_effect(kind, parsed_path) {
                return Err(format!(
                    "field_policy: path '{}' is not valid for effect kind '{}'",
                    path, kind
                ));
            }
        }

        for i in 0..parsed_paths.len() {
            for j in (i + 1)..parsed_paths.len() {
                if field_policy_paths_overlap(&parsed_paths[i], &parsed_paths[j]) {
                    return Err(format!(
                        "field_policy: overlapping paths '{}' and '{}' for effect kind '{}' \
                         (ancestor/descendant overlap)",
                        paths[i], paths[j], kind
                    ));
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validate_rejects_invalid_root() {
        let mut policy = HashMap::new();
        policy.insert("Http".to_string(), vec!["prompt".to_string()]);
        let err = validate_field_policy(&policy).unwrap_err();
        assert!(err.contains("not valid for effect kind 'Http'"));
    }

    #[test]
    fn validate_rejects_wildcard_overlap() {
        let mut policy = HashMap::new();
        policy.insert(
            "Http".to_string(),
            vec!["headers.*".to_string(), "headers.Authorization".to_string()],
        );
        let err = validate_field_policy(&policy).unwrap_err();
        assert!(err.contains("overlapping"));
    }
}
