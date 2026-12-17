use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use axum::http::{HeaderMap, HeaderValue};
use tokio::process::Command;

use crate::auth::{Audience, AuthService};
use crate::error::RouterError;
use crate::exec::{AuthorityClass, ExecRequest, ExecResult, RingLevel};

const ALLOWED_BINARIES: &[&str] = &["cargo", "rustc", "rustfmt", "rust-analyzer", "git"];
const MAX_OUTPUT_BYTES: usize = 256 * 1024;
const DEFAULT_EXEC_TIMEOUT_SECS: u64 = 120;
const MAX_EXEC_TIMEOUT_SECS: u64 = 600;

/// Ring-confined local executor for `--profile local`.
/// Enforces per-session `aud=servant, scope=exec:session` token checks, binary allowlist,
/// CORE vs WORKING worktree isolation, scrubbed environment, and bounded output.
pub struct RingSandboxExecutor {
    data_dir: PathBuf,
    core_root: Option<PathBuf>,
    auth: Option<Arc<AuthService>>,
    require_servant_token: bool,
}

impl RingSandboxExecutor {
    pub fn new(
        data_dir: impl Into<PathBuf>,
        core_root: Option<PathBuf>,
        auth: Option<Arc<AuthService>>,
        require_servant_token: bool,
    ) -> Self {
        Self {
            data_dir: data_dir.into(),
            core_root,
            auth,
            require_servant_token,
        }
    }

    fn validate_binary(cmd: &str) -> Result<&str, RouterError> {
        let trimmed = cmd.trim();
        if trimmed.is_empty()
            || trimmed.contains('/')
            || trimmed.contains('\\')
            || trimmed.contains(' ')
        {
            return Err(RouterError::Forbidden(format!(
                "command '{trimmed}' is not an allowlisted bare binary"
            )));
        }
        if !ALLOWED_BINARIES.contains(&trimmed) {
            return Err(RouterError::Forbidden(format!(
                "binary '{trimmed}' is not permitted in RingSandbox"
            )));
        }
        Ok(trimmed)
    }

    fn validate_args(bin: &str, args: &[String], ring: RingLevel) -> Result<(), RouterError> {
        for arg in args {
            if arg.contains('\0')
                || arg.contains(';')
                || arg.contains('|')
                || arg.contains('&')
                || arg.contains('`')
                || arg.contains("$(")
            {
                return Err(RouterError::Forbidden(
                    "shell metacharacters are forbidden in RingSandbox args".into(),
                ));
            }
        }
        if bin == "git" && matches!(ring, RingLevel::Worker | RingLevel::Swarm) {
            let sub = args.first().map(String::as_str).unwrap_or("");
            let allowed_git = matches!(
                sub,
                "status" | "diff" | "log" | "rev-parse" | "worktree" | "show" | "branch"
            );
            if !allowed_git {
                return Err(RouterError::Forbidden(format!(
                    "git subcommand '{sub}' is not allowed for ring {ring:?}"
                )));
            }
        }
        Ok(())
    }

    fn resolve_workdir(&self, req: &ExecRequest) -> Result<PathBuf, RouterError> {
        // Worker and Swarm rings are ALWAYS confined to Working authority inside isolated worktrees.
        if req.authority == AuthorityClass::Core && !matches!(req.ring, RingLevel::Operator) {
            return Err(RouterError::Forbidden(
                "CORE authority writes/execution require Operator ring approval".into(),
            ));
        }

        let base = if req.authority == AuthorityClass::Core {
            self.core_root.clone().ok_or_else(|| {
                RouterError::Forbidden("core_root is not configured for CORE execution".into())
            })?
        } else {
            let session = req
                .session_id
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or("default");
            if session.contains('/') || session.contains('\\') || session.contains("..") {
                return Err(RouterError::Forbidden(
                    "invalid session_id for worktree path".into(),
                ));
            }
            let dir = self.data_dir.join("worktrees").join(session);
            std::fs::create_dir_all(&dir).map_err(|e| {
                RouterError::Internal(format!("create worktree dir {}: {e}", dir.display()))
            })?;
            dir
        };

        let base_canon = base.canonicalize().map_err(|e| {
            RouterError::Internal(format!("canonicalize base {}: {e}", base.display()))
        })?;

        if let Some(ref rel) = req.rel_cwd {
            let trimmed = rel.trim();
            if trimmed.starts_with('/')
                || trimmed.starts_with('\\')
                || trimmed.contains("..")
                || trimmed.contains('\0')
            {
                return Err(RouterError::Forbidden(
                    "path traversal or absolute rel_cwd forbidden in RingSandbox".into(),
                ));
            }
            let target = base_canon.join(trimmed);
            if !target.exists() {
                return Err(RouterError::NotFound(format!(
                    "rel_cwd '{}' does not exist in sandbox",
                    trimmed
                )));
            }
            let target_canon = target
                .canonicalize()
                .map_err(|e| RouterError::Forbidden(format!("cannot canonicalize rel_cwd: {e}")))?;
            if !target_canon.starts_with(&base_canon) {
                return Err(RouterError::Forbidden(
                    "rel_cwd escapes sandbox worktree boundary".into(),
                ));
            }
            Ok(target_canon)
        } else {
            Ok(base_canon)
        }
    }

    async fn verify_token(&self, req: &ExecRequest) -> Result<(), RouterError> {
        if !self.require_servant_token {
            return Ok(());
        }
        let Some(ref auth) = self.auth else {
            return Err(RouterError::Unauthorized(
                "AuthService not attached to RingSandbox".into(),
            ));
        };
        let raw_tok = req
            .servant_token
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                RouterError::Unauthorized(
                    "missing per-session aud=servant token for RingSandbox".into(),
                )
            })?;
        let mut headers = HeaderMap::new();
        let hv = HeaderValue::from_str(&format!("Bearer {raw_tok}"))
            .map_err(|_| RouterError::Unauthorized("malformed servant token".into()))?;
        headers.insert(axum::http::header::AUTHORIZATION, hv);
        auth.verify_vault_request(&headers, Audience::Servant, Some("exec:session"), true)
            .await?;
        Ok(())
    }

    pub async fn execute(&self, req: ExecRequest) -> Result<ExecResult, RouterError> {
        self.verify_token(&req).await?;
        let bin = Self::validate_binary(&req.command)?;
        Self::validate_args(bin, &req.args, req.ring)?;
        let workdir = self.resolve_workdir(&req)?;

        let timeout = Duration::from_secs(
            req.timeout_secs
                .unwrap_or(DEFAULT_EXEC_TIMEOUT_SECS)
                .clamp(1, MAX_EXEC_TIMEOUT_SECS),
        );

        let mut cmd = Command::new(bin);
        cmd.args(&req.args)
            .current_dir(&workdir)
            .env_clear()
            .kill_on_drop(true);

        // Re-inject strictly allowlisted toolchain environment variables only
        for var in ["PATH", "RUSTUP_HOME", "CARGO_HOME", "HOME", "TMPDIR"] {
            if let Ok(val) = std::env::var(var) {
                cmd.env(var, val);
            }
        }

        let fut = cmd.output();
        match tokio::time::timeout(timeout, fut).await {
            Ok(Ok(output)) => {
                let stdout = truncate_utf8(&output.stdout, MAX_OUTPUT_BYTES);
                let stderr = truncate_utf8(&output.stderr, MAX_OUTPUT_BYTES);
                Ok(ExecResult {
                    exit_code: output.status.code().unwrap_or(-1),
                    stdout,
                    stderr,
                    timed_out: false,
                    workdir: workdir.display().to_string(),
                })
            }
            Ok(Err(e)) => Err(RouterError::Internal(format!(
                "failed spawning '{bin}' in {}: {e}",
                Path::new(&workdir).display()
            ))),
            Err(_) => Ok(ExecResult {
                exit_code: -1,
                stdout: String::new(),
                stderr: format!("command timed out after {}s", timeout.as_secs()),
                timed_out: true,
                workdir: workdir.display().to_string(),
            }),
        }
    }
}

fn truncate_utf8(bytes: &[u8], max: usize) -> String {
    if bytes.len() <= max {
        String::from_utf8_lossy(bytes).into_owned()
    } else {
        let mut s = String::from_utf8_lossy(&bytes[..max]).into_owned();
        s.push_str("\n...[truncated]");
        s
    }
}
