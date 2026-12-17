use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use crate::error::RouterError;
use crate::protocols::RustExecRunner;

#[cfg(feature = "local-exec")]
pub mod ring_sandbox;
pub mod servant;
pub mod wake_daemon;

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum RingLevel {
    Operator,
    AgentAdmin,
    #[default]
    Worker,
    Swarm,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AuthorityClass {
    Core,
    #[default]
    Working,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecRequest {
    pub command: String,
    #[serde(default)]
    pub args: Vec<String>,
    #[serde(default)]
    pub ring: RingLevel,
    #[serde(default)]
    pub authority: AuthorityClass,
    #[serde(default)]
    pub session_id: Option<String>,
    #[serde(default)]
    pub rel_cwd: Option<String>,
    #[serde(default)]
    pub timeout_secs: Option<u64>,
    #[serde(default)]
    pub servant_token: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ExecResult {
    pub exit_code: i32,
    pub stdout: String,
    pub stderr: String,
    pub timed_out: bool,
    pub workdir: String,
}

/// Zero-cost enum-dispatched execution plane.
/// `--profile cloud` and `--profile vm` ALWAYS bind `Executor::None`.
#[derive(Clone)]
pub enum Executor {
    None,
    #[cfg(feature = "local-exec")]
    RingSandbox(Arc<ring_sandbox::RingSandboxExecutor>),
    RustServant(Arc<servant::ServantClient>),
}

impl Executor {
    pub async fn execute(&self, req: ExecRequest) -> Result<ExecResult, RouterError> {
        match self {
            Self::None => Err(RouterError::Forbidden(
                "local execution disabled on this profile".into(),
            )),
            #[cfg(feature = "local-exec")]
            Self::RingSandbox(sandbox) => sandbox.execute(req).await,
            Self::RustServant(client) => client.execute(req).await,
        }
    }
}

impl RustExecRunner for Executor {
    fn exec<'a>(
        &'a self,
        args: Value,
    ) -> Pin<Box<dyn Future<Output = Result<Value, RouterError>> + Send + 'a>> {
        Box::pin(async move {
            let req: ExecRequest = serde_json::from_value(args).map_err(|e| {
                RouterError::BadRequest(format!("invalid rust_exec request payload: {e}"))
            })?;
            let res = self.execute(req).await?;
            Ok(json!(res))
        })
    }
}
