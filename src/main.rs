use std::sync::Arc;
use std::time::Duration;

use clap::Parser;
use tokio::net::TcpListener;

use grandkeep_server::auth::AuthService;
use grandkeep_server::config::{CliArgs, Profile, Settings, StoreBackendKind};
use grandkeep_server::dispatch::Dispatcher;
use grandkeep_server::dispatch::registry::NodeRegistry;
use grandkeep_server::edge::serve;
use grandkeep_server::edge::shutdown::ShutdownCoordinator;
use grandkeep_server::error::AppError;
use grandkeep_server::protocols::{ProtocolState, build_full_router};
use grandkeep_server::providers::tier::TierRouter;
use grandkeep_server::secret::{AdcTokenProvider, SecretLoader};
use grandkeep_server::store::Store;
use grandkeep_server::store::repos::{InboxRepo, NodeRepo, ReplayRepo, SessionRepo, TaskRepo};
use grandkeep_server::telemetry::{BuildInfo, init_telemetry};

#[tokio::main]
async fn main() {
    if let Err(err) = run().await {
        eprintln!("startup failed: {err}");
        std::process::exit(1);
    }
}

async fn run() -> Result<(), AppError> {
    let cli = CliArgs::parse();
    let settings = Settings::load(cli)?;
    init_telemetry(settings.profile);

    for warning in &settings.warnings {
        tracing::warn!("{warning}");
    }

    let adc = match settings.profile {
        Profile::Cloud | Profile::Vm => {
            Some(AdcTokenProvider::metadata_server(reqwest::Client::new()))
        }
        Profile::Local => Some(AdcTokenProvider::gcloud_cli()),
    };

    let secrets = SecretLoader::load(settings.profile, &settings, adc.as_ref()).await?;
    let info = BuildInfo::for_profile(settings.profile);

    let store = match settings.store {
        #[cfg(feature = "store-redb")]
        StoreBackendKind::Redb => {
            let db_path = settings.data_dir.join("state.redb");
            Store::Redb(grandkeep_server::store::redb_store::RedbStore::open(
                &db_path,
            )?)
        }
        #[cfg(not(feature = "store-redb"))]
        StoreBackendKind::Redb => {
            return Err(AppError::Config(
                "store=redb requested but binary built without store-redb feature".into(),
            ));
        }
        #[cfg(feature = "store-firestore")]
        StoreBackendKind::Firestore => {
            let project = settings
                .gcp_project
                .as_deref()
                .ok_or_else(|| AppError::Config("gcp_project required for Firestore".into()))?;
            let provider = adc.unwrap_or_else(AdcTokenProvider::gcloud_cli);
            Store::Firestore(grandkeep_server::store::firestore::FsStore::for_grandkeep(
                project, provider,
            ))
        }
        #[cfg(not(feature = "store-firestore"))]
        StoreBackendKind::Firestore => {
            return Err(AppError::Config(
                "store=firestore requested but binary built without store-firestore feature".into(),
            ));
        }
    };

    let store = Arc::new(store);
    let replay_repo = ReplayRepo::new(store.clone());
    let auth = Arc::new(AuthService::new(
        &secrets,
        replay_repo,
        settings.allowed_ws_origins.clone(),
        settings.strict_v1_auth,
        settings.profile == Profile::Cloud,
        120,
    )?);

    let tiers = Arc::new(TierRouter::from_settings(&settings, &secrets)?);
    tiers.run_local_canaries().await;

    let registry = Arc::new(NodeRegistry::new(NodeRepo::new(store.clone())));
    let hydrated_nodes = registry
        .hydrate_from_store()
        .await
        .map_err(|e| AppError::Store(e.to_string()))?;
    let dispatcher = Arc::new(Dispatcher::new(registry.clone()));

    let shutdown = ShutdownCoordinator::new(Duration::from_secs(settings.drain_budget_secs));
    let signal_coord = shutdown.clone();
    tokio::spawn(async move {
        signal_coord.wait_for_os_signal().await;
    });

    let protocol_state = ProtocolState::new(
        auth,
        shutdown.clone(),
        info.clone(),
        tiers,
        registry,
        dispatcher,
        TaskRepo::new(store.clone()),
        SessionRepo::new(store.clone()),
        InboxRepo::new(store),
        settings.mcp_stateful,
    );
    let router = build_full_router(protocol_state, &settings.allowed_cors_origins, None);

    let listener = TcpListener::bind(settings.bind)
        .await
        .map_err(|e| AppError::Bind(format!("failed to bind {}: {e}", settings.bind)))?;

    tracing::info!(
        profile = info.profile,
        version = info.version,
        bind = %settings.bind,
        store = ?settings.store,
        hydrated_nodes,
        "grandkeep-server listening"
    );

    serve(listener, router, shutdown).await
}
