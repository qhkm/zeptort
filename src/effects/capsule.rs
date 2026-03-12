use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use base64::Engine;
use serde::{Deserialize, Serialize};
use tokio::io::AsyncReadExt;

use crate::core::effect::{EffectId, EffectResult, EffectStatus};
use crate::core::object::ObjectRef;
use crate::durability::artifact_store::ArtifactBackend;

#[derive(Debug, Clone, Copy, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionClass {
    Trusted,
    #[default]
    Standard,
    Untrusted,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct SandboxWorkspace {
    pub host_path: Option<PathBuf>,
    #[serde(default = "default_guest_workspace")]
    pub guest_path: PathBuf,
    pub size_mib: Option<u64>,
}

impl Default for SandboxWorkspace {
    fn default() -> Self {
        Self {
            host_path: None,
            guest_path: default_guest_workspace(),
            size_mib: None,
        }
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct SandboxArtifactRequest {
    pub path: String,
    pub media_type: Option<String>,
    pub ttl_ms: Option<u64>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct SandboxArtifactResult {
    pub path: String,
    pub host_path: Option<String>,
    pub data_base64: Option<String>,
    pub object_ref: Option<ObjectRef>,
    pub error: Option<String>,
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub struct SandboxExecRequest {
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub env: HashMap<String, String>,
    #[serde(default)]
    pub workspace: SandboxWorkspace,
    pub timeout_sec: Option<u64>,
    #[serde(default)]
    pub execution_class: ExecutionClass,
    #[serde(default)]
    pub artifacts: Vec<SandboxArtifactRequest>,
}

impl SandboxExecRequest {
    pub fn from_value(input: &serde_json::Value) -> Result<Self, String> {
        serde_json::from_value(input.clone()).map_err(|e| format!("invalid SandboxExec input: {e}"))
    }
}

#[derive(Debug, Clone, Deserialize, Serialize, PartialEq)]
pub struct CapsuleReportPayload {
    pub exit_code: Option<i32>,
    pub exit_signal: Option<i32>,
    pub killed_by: Option<String>,
    pub wall_time_ms: u128,
    pub peak_memory_mib: Option<u64>,
    pub init_error: Option<String>,
    pub actual_isolation: Option<String>,
    pub actual_security: Option<String>,
}

fn default_guest_workspace() -> PathBuf {
    PathBuf::from("/workspace")
}

fn shell_escape(value: &str) -> String {
    if value.is_empty() {
        return "''".to_string();
    }
    format!("'{}'", value.replace('\'', "'\"'\"'"))
}

fn shell_script(req: &SandboxExecRequest, working_dir: &str) -> String {
    let mut command = String::new();
    command.push_str("cd ");
    command.push_str(&shell_escape(working_dir));
    command.push_str(" && exec ");
    command.push_str(&shell_escape(&req.command));
    for arg in &req.args {
        command.push(' ');
        command.push_str(&shell_escape(arg));
    }
    command
}

fn current_millis(duration: std::time::Duration) -> u128 {
    duration.as_millis()
}

fn string_isolation(value: zeptocapsule::Isolation) -> &'static str {
    match value {
        zeptocapsule::Isolation::Process => "process",
        zeptocapsule::Isolation::Namespace => "namespace",
        zeptocapsule::Isolation::Firecracker => "firecracker",
    }
}

fn string_security(value: zeptocapsule::SecurityProfile) -> &'static str {
    match value {
        zeptocapsule::SecurityProfile::Dev => "dev",
        zeptocapsule::SecurityProfile::Standard => "standard",
        zeptocapsule::SecurityProfile::Hardened => "hardened",
    }
}

fn string_violation(value: zeptocapsule::ResourceViolation) -> &'static str {
    match value {
        zeptocapsule::ResourceViolation::WallClock => "wall_clock",
        zeptocapsule::ResourceViolation::Memory => "memory",
        zeptocapsule::ResourceViolation::MaxPids => "max_pids",
    }
}

fn path_search(binary: &str) -> Option<PathBuf> {
    let path_env = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_env) {
        let candidate = dir.join(binary);
        if candidate.is_file() {
            return Some(candidate);
        }
    }
    None
}

fn discover_init_binary() -> Option<PathBuf> {
    std::env::var_os("ZEPTOCAPSULE_INIT_BINARY")
        .map(PathBuf::from)
        .or_else(|| path_search("zk-init"))
}

fn firecracker_config_from_env() -> Option<zeptocapsule::FirecrackerConfig> {
    let firecracker_bin = std::env::var_os("ZEPTOCAPSULE_FC_BIN").map(PathBuf::from)?;
    let kernel_path = std::env::var_os("ZEPTOCAPSULE_FC_KERNEL").map(PathBuf::from)?;
    let rootfs_path = std::env::var_os("ZEPTOCAPSULE_FC_ROOTFS").map(PathBuf::from)?;
    let tap_name = std::env::var("ZEPTOCAPSULE_FC_TAP").ok();
    Some(zeptocapsule::FirecrackerConfig {
        firecracker_bin,
        kernel_path,
        rootfs_path,
        vcpus: None,
        memory_mib: None,
        enable_network: false,
        tap_name,
    })
}

fn build_capsule_spec(req: &SandboxExecRequest) -> zeptocapsule::CapsuleSpec {
    let timeout_sec = req.timeout_sec.unwrap_or(60);
    let workspace = zeptocapsule::WorkspaceConfig {
        host_path: req.workspace.host_path.clone(),
        guest_path: req.workspace.guest_path.clone(),
        size_mib: req.workspace.size_mib,
    };

    let mut spec = zeptocapsule::CapsuleSpec {
        workspace,
        limits: zeptocapsule::ResourceLimits {
            timeout_sec,
            memory_mib: None,
            cpu_quota: None,
            max_pids: None,
        },
        ..Default::default()
    };

    match req.execution_class {
        ExecutionClass::Trusted => {
            spec.isolation = zeptocapsule::Isolation::Process;
            spec.security = zeptocapsule::SecurityProfile::Dev;
        }
        ExecutionClass::Standard => {
            if let Some(init_binary) = discover_init_binary() {
                spec.isolation = zeptocapsule::Isolation::Namespace;
                spec.security = zeptocapsule::SecurityProfile::Standard;
                spec.init_binary = Some(init_binary);
                spec.fallback = Some(vec![(
                    zeptocapsule::Isolation::Process,
                    zeptocapsule::SecurityProfile::Dev,
                )]);
            } else {
                spec.isolation = zeptocapsule::Isolation::Process;
                spec.security = zeptocapsule::SecurityProfile::Dev;
            }
        }
        ExecutionClass::Untrusted => {
            if let Some(init_binary) = discover_init_binary() {
                spec.init_binary = Some(init_binary);
            }
            if let Some(fc) = firecracker_config_from_env() {
                spec.isolation = zeptocapsule::Isolation::Firecracker;
                spec.security = zeptocapsule::SecurityProfile::Hardened;
                spec.firecracker = Some(fc);
                spec.fallback = Some(vec![
                    (
                        zeptocapsule::Isolation::Namespace,
                        zeptocapsule::SecurityProfile::Hardened,
                    ),
                    (
                        zeptocapsule::Isolation::Namespace,
                        zeptocapsule::SecurityProfile::Standard,
                    ),
                    (
                        zeptocapsule::Isolation::Process,
                        zeptocapsule::SecurityProfile::Dev,
                    ),
                ]);
            } else if spec.init_binary.is_some() {
                spec.isolation = zeptocapsule::Isolation::Namespace;
                spec.security = zeptocapsule::SecurityProfile::Hardened;
                spec.fallback = Some(vec![
                    (
                        zeptocapsule::Isolation::Namespace,
                        zeptocapsule::SecurityProfile::Standard,
                    ),
                    (
                        zeptocapsule::Isolation::Process,
                        zeptocapsule::SecurityProfile::Dev,
                    ),
                ]);
            } else {
                spec.isolation = zeptocapsule::Isolation::Process;
                spec.security = zeptocapsule::SecurityProfile::Dev;
            }
        }
    }

    spec
}

fn map_guest_artifact_to_host(
    artifact_path: &str,
    guest_root: &Path,
    host_root: &Path,
) -> Result<PathBuf, String> {
    let artifact = Path::new(artifact_path);
    let relative = if artifact.is_absolute() {
        artifact.strip_prefix(guest_root).map_err(|_| {
            format!(
                "artifact path {artifact_path} is outside guest workspace {}",
                guest_root.display()
            )
        })?
    } else {
        artifact
    };
    Ok(host_root.join(relative))
}

fn collect_artifacts(
    req: &SandboxExecRequest,
    artifact_store: Option<&Arc<dyn ArtifactBackend>>,
) -> Vec<SandboxArtifactResult> {
    let Some(host_root) = req.workspace.host_path.as_ref() else {
        return req
            .artifacts
            .iter()
            .map(|artifact| SandboxArtifactResult {
                path: artifact.path.clone(),
                host_path: None,
                data_base64: None,
                object_ref: None,
                error: Some("workspace.host_path is required to collect artifacts".into()),
            })
            .collect();
    };

    req.artifacts
        .iter()
        .map(|artifact| {
            let mapped =
                map_guest_artifact_to_host(&artifact.path, &req.workspace.guest_path, host_root);
            match mapped {
                Ok(host_path) => match std::fs::read(&host_path) {
                    Ok(bytes) => {
                        let media_type = artifact
                            .media_type
                            .as_deref()
                            .unwrap_or("application/octet-stream");
                        match artifact_store {
                            Some(store) => match store.store(&bytes, media_type, artifact.ttl_ms) {
                                Ok(object_ref) => SandboxArtifactResult {
                                    path: artifact.path.clone(),
                                    host_path: Some(host_path.display().to_string()),
                                    data_base64: None,
                                    object_ref: Some(object_ref),
                                    error: None,
                                },
                                Err(error) => SandboxArtifactResult {
                                    path: artifact.path.clone(),
                                    host_path: Some(host_path.display().to_string()),
                                    data_base64: Some(
                                        base64::engine::general_purpose::STANDARD.encode(bytes),
                                    ),
                                    object_ref: None,
                                    error: Some(format!("artifact store: {error}")),
                                },
                            },
                            None => SandboxArtifactResult {
                                path: artifact.path.clone(),
                                host_path: Some(host_path.display().to_string()),
                                data_base64: Some(
                                    base64::engine::general_purpose::STANDARD.encode(bytes),
                                ),
                                object_ref: None,
                                error: None,
                            },
                        }
                    }
                    Err(error) => SandboxArtifactResult {
                        path: artifact.path.clone(),
                        host_path: Some(host_path.display().to_string()),
                        data_base64: None,
                        object_ref: None,
                        error: Some(error.to_string()),
                    },
                },
                Err(error) => SandboxArtifactResult {
                    path: artifact.path.clone(),
                    host_path: None,
                    data_base64: None,
                    object_ref: None,
                    error: Some(error),
                },
            }
        })
        .collect()
}

fn report_payload(report: &zeptocapsule::CapsuleReport) -> CapsuleReportPayload {
    CapsuleReportPayload {
        exit_code: report.exit_code,
        exit_signal: report.exit_signal,
        killed_by: report.killed_by.map(string_violation).map(str::to_string),
        wall_time_ms: current_millis(report.wall_time),
        peak_memory_mib: report.peak_memory_mib,
        init_error: report.init_error.clone(),
        actual_isolation: report
            .actual_isolation
            .map(string_isolation)
            .map(str::to_string),
        actual_security: report
            .actual_security
            .map(string_security)
            .map(str::to_string),
    }
}

pub async fn execute_sandbox(
    effect_id: EffectId,
    input: &serde_json::Value,
    artifact_store: Option<Arc<dyn ArtifactBackend>>,
) -> EffectResult {
    let request = match SandboxExecRequest::from_value(input) {
        Ok(request) => request,
        Err(error) => return EffectResult::failure(effect_id, error),
    };

    let working_dir = if matches!(request.execution_class, ExecutionClass::Trusted) {
        request
            .workspace
            .host_path
            .clone()
            .unwrap_or_else(|| PathBuf::from("."))
            .display()
            .to_string()
    } else {
        request.workspace.guest_path.display().to_string()
    };
    let shell = shell_script(&request, &working_dir);
    let spec = build_capsule_spec(&request);

    let mut capsule = match zeptocapsule::create(spec) {
        Ok(capsule) => capsule,
        Err(error) => {
            return EffectResult::failure(effect_id, format!("capsule create failed: {error}"))
        }
    };

    let mut child = match capsule.spawn("/bin/sh", &["-lc", &shell], request.env.clone()) {
        Ok(child) => child,
        Err(error) => {
            return EffectResult::failure(effect_id, format!("capsule spawn failed: {error}"))
        }
    };

    drop(child.stdin);

    let mut stdout_buf = Vec::new();
    let mut stderr_buf = Vec::new();
    let read_result = tokio::try_join!(
        child.stdout.read_to_end(&mut stdout_buf),
        child.stderr.read_to_end(&mut stderr_buf),
    );
    if let Err(error) = read_result {
        return EffectResult::failure(effect_id, format!("capsule I/O failed: {error}"));
    }

    let report = match capsule.destroy() {
        Ok(report) => report,
        Err(error) => {
            return EffectResult::failure(effect_id, format!("capsule destroy failed: {error}"))
        }
    };

    let output = serde_json::json!({
      "stdout": String::from_utf8_lossy(&stdout_buf),
      "stderr": String::from_utf8_lossy(&stderr_buf),
      "exit_code": report.exit_code,
      "exit_signal": report.exit_signal,
      "timed_out": report.killed_by == Some(zeptocapsule::ResourceViolation::WallClock),
      "artifacts": collect_artifacts(&request, artifact_store.as_ref()),
      "capsule_report": report_payload(&report),
    });

    if report.killed_by == Some(zeptocapsule::ResourceViolation::WallClock) {
        EffectResult {
            effect_id,
            status: EffectStatus::TimedOut,
            output: Some(output),
            error: Some("sandbox execution timed out".into()),
        }
    } else {
        EffectResult::success(effect_id, output)
    }
}

pub async fn execute_cli(
    effect_id: EffectId,
    input: &serde_json::Value,
    artifact_store: Option<Arc<dyn ArtifactBackend>>,
) -> EffectResult {
    let normalized = if input.get("execution_class").is_some() {
        input.clone()
    } else {
        let mut object = match input.as_object() {
            Some(object) => object.clone(),
            None => {
                return EffectResult::failure(
                    effect_id,
                    "invalid CliExec input: expected JSON object",
                )
            }
        };
        object.insert(
            "execution_class".into(),
            serde_json::Value::String("trusted".into()),
        );
        serde_json::Value::Object(object)
    };

    execute_sandbox(effect_id, &normalized, artifact_store).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::durability::artifact_store::{ArtifactBackend, SqliteArtifactStore};
    use std::sync::Arc;

    #[test]
    fn parse_request_defaults() {
        let parsed = SandboxExecRequest::from_value(&serde_json::json!({
          "command": "/bin/echo",
        }))
        .unwrap();
        assert_eq!(parsed.command, "/bin/echo");
        assert_eq!(parsed.execution_class, ExecutionClass::Standard);
        assert_eq!(parsed.workspace.guest_path, PathBuf::from("/workspace"));
    }

    #[tokio::test]
    async fn trusted_sandbox_exec_returns_stdio() {
        let workspace =
            std::env::temp_dir().join(format!("zeptort-sandbox-{}", std::process::id()));
        std::fs::create_dir_all(&workspace).unwrap();

        let result = execute_sandbox(
            EffectId::new(),
            &serde_json::json!({
              "command": "/bin/sh",
              "args": ["-c", "printf hello; printf warn >&2"],
              "execution_class": "trusted",
              "workspace": {
                "host_path": workspace,
              }
            }),
            None,
        )
        .await;

        assert_eq!(result.status, EffectStatus::Succeeded);
        let output = result.output.unwrap();
        assert_eq!(output["stdout"], "hello");
        assert_eq!(output["stderr"], "warn");
        assert_eq!(output["capsule_report"]["actual_isolation"], "process");
    }

    #[tokio::test]
    async fn trusted_sandbox_collects_requested_artifacts() {
        let workspace =
            std::env::temp_dir().join(format!("zeptort-artifact-{}", std::process::id()));
        std::fs::create_dir_all(&workspace).unwrap();

        let result = execute_sandbox(
            EffectId::new(),
            &serde_json::json!({
              "command": "/bin/sh",
              "args": ["-c", "printf data > out.txt"],
              "execution_class": "trusted",
              "workspace": {
                "host_path": workspace,
              },
              "artifacts": [
                { "path": "out.txt" }
                ]
            }),
            None,
        )
        .await;

        assert_eq!(result.status, EffectStatus::Succeeded);
        let artifacts = result.output.unwrap()["artifacts"]
            .as_array()
            .unwrap()
            .clone();
        assert_eq!(artifacts.len(), 1);
        let data = artifacts[0]["data_base64"].as_str().unwrap();
        let decoded = base64::engine::general_purpose::STANDARD
            .decode(data)
            .unwrap();
        assert_eq!(decoded, b"data");
        assert!(artifacts[0]["object_ref"].is_null());
    }

    #[tokio::test]
    async fn cli_exec_defaults_to_trusted_execution() {
        let result = execute_cli(
            EffectId::new(),
            &serde_json::json!({
              "command": "/bin/sh",
              "args": ["-c", "printf cli"],
            }),
            None,
        )
        .await;

        assert_eq!(result.status, EffectStatus::Succeeded);
        let output = result.output.unwrap();
        assert_eq!(output["stdout"], "cli");
        assert_eq!(output["capsule_report"]["actual_isolation"], "process");
    }

    #[tokio::test]
    async fn sandbox_artifacts_store_object_refs_when_store_available() {
        let workspace =
            std::env::temp_dir().join(format!("zeptort-object-artifact-{}", std::process::id()));
        std::fs::create_dir_all(&workspace).unwrap();
        let store: Arc<dyn ArtifactBackend> =
            Arc::new(SqliteArtifactStore::open_in_memory().unwrap());

        let result = execute_sandbox(
            EffectId::new(),
            &serde_json::json!({
              "command": "/bin/sh",
              "args": ["-c", "printf durable > out.txt"],
              "execution_class": "trusted",
              "workspace": {
                "host_path": workspace,
              },
              "artifacts": [
                { "path": "out.txt", "media_type": "text/plain", "ttl_ms": 1000 }
              ]
            }),
            Some(store.clone()),
        )
        .await;

        assert_eq!(result.status, EffectStatus::Succeeded);
        let artifacts = result.output.unwrap()["artifacts"]
            .as_array()
            .unwrap()
            .clone();
        let artifact = &artifacts[0];
        assert!(artifact["data_base64"].is_null());
        let object_id = artifact["object_ref"]["object_id"]
            .as_u64()
            .expect("should have object ref");
        let (_, data) = store
            .retrieve(&crate::core::object::ObjectId::from_raw(object_id))
            .unwrap();
        assert_eq!(data, b"durable");
    }
}
