use clap::Parser;
use grandkeep_server::config::{CliArgs, Profile, Settings};
use grandkeep_server::error::AppError;
use grandkeep_server::secret::{AdcTokenProvider, SecretLoader};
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

    tracing::info!(
        profile = info.profile,
        version = info.version,
        bind = %settings.bind,
        store = ?settings.store,
        signing_keys = secrets.signing_keys.len(),
        gemini_keys = secrets.gemini_keys.len(),
        "grandkeep-server foundation booted"
    );

    Ok(())
}
