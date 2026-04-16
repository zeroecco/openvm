use std::{net::SocketAddr, path::PathBuf, time::Duration};

use clap::{Parser, Subcommand, ValueEnum};
use eyre::{Context, Result};
use openvm_prover_app::{
    api,
    job::{JobRecord, JobSpec, SubmitJobResponse, WorkerCapability},
    worker::{self, AgentConfig},
};
use tracing_subscriber::EnvFilter;
use uuid::Uuid;

#[derive(Parser)]
#[command(
    name = "openvm-prover",
    about = "Standalone OpenVM prover orchestration app"
)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    Api {
        #[arg(long, default_value = "127.0.0.1:8081")]
        bind_addr: SocketAddr,
        #[arg(long, default_value = "./var/openvm-prover")]
        state_dir: PathBuf,
        #[arg(long, default_value_t = 30)]
        requeue_interval_secs: u64,
    },
    Agent {
        #[arg(long, default_value = "http://127.0.0.1:8081")]
        api_url: String,
        #[arg(long)]
        worker_id: Option<String>,
        #[arg(long, value_enum, default_value_t = CapabilityArg::Any)]
        capability: CapabilityArg,
        #[arg(long, default_value_t = 900)]
        lease_secs: u64,
        #[arg(long, default_value_t = 1000)]
        poll_interval_ms: u64,
        #[arg(long)]
        max_jobs: Option<usize>,
    },
    Submit {
        #[arg(long, default_value = "http://127.0.0.1:8081")]
        api_url: String,
        #[arg(long)]
        spec: PathBuf,
    },
    Status {
        #[arg(long, default_value = "http://127.0.0.1:8081")]
        api_url: String,
        #[arg(long)]
        id: Uuid,
    },
    List {
        #[arg(long, default_value = "http://127.0.0.1:8081")]
        api_url: String,
    },
}

#[derive(Clone, Copy, Debug, ValueEnum)]
enum CapabilityArg {
    Cpu,
    Gpu,
    Any,
}

impl From<CapabilityArg> for WorkerCapability {
    fn from(value: CapabilityArg) -> Self {
        match value {
            CapabilityArg::Cpu => WorkerCapability::Cpu,
            CapabilityArg::Gpu => WorkerCapability::Gpu,
            CapabilityArg::Any => WorkerCapability::Any,
        }
    }
}

#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::from_default_env())
        .init();

    match Cli::parse().command {
        Command::Api {
            bind_addr,
            state_dir,
            requeue_interval_secs,
        } => {
            api::run(
                bind_addr,
                state_dir,
                Duration::from_secs(requeue_interval_secs),
            )
            .await
        }
        Command::Agent {
            api_url,
            worker_id,
            capability,
            lease_secs,
            poll_interval_ms,
            max_jobs,
        } => {
            let worker_id = worker_id.unwrap_or_else(|| format!("worker-{}", Uuid::new_v4()));
            worker::run(AgentConfig {
                api_url,
                worker_id,
                capability: capability.into(),
                lease_secs,
                poll_interval: Duration::from_millis(poll_interval_ms),
                max_jobs,
            })
            .await
        }
        Command::Submit { api_url, spec } => submit_job(&api_url, &spec).await,
        Command::Status { api_url, id } => get_job(&api_url, id).await.map(|job| {
            println!("{}", serde_json::to_string_pretty(&job).unwrap());
        }),
        Command::List { api_url } => list_jobs(&api_url).await.map(|jobs| {
            println!("{}", serde_json::to_string_pretty(&jobs).unwrap());
        }),
    }
}

async fn submit_job(api_url: &str, spec_path: &std::path::Path) -> Result<()> {
    let spec_bytes = std::fs::read(spec_path)
        .with_context(|| format!("failed reading job spec {}", spec_path.display()))?;
    let spec: JobSpec = serde_json::from_slice(&spec_bytes)
        .with_context(|| format!("failed parsing job spec {}", spec_path.display()))?;

    let client = reqwest::Client::new();
    let response = client
        .post(format!("{api_url}/v1/jobs"))
        .json(&spec)
        .send()
        .await?
        .error_for_status()?;
    let body: SubmitJobResponse = response.json().await?;
    println!("{}", serde_json::to_string_pretty(&body.job)?);
    Ok(())
}

async fn get_job(api_url: &str, id: Uuid) -> Result<JobRecord> {
    let client = reqwest::Client::new();
    let response = client
        .get(format!("{api_url}/v1/jobs/{id}"))
        .send()
        .await?
        .error_for_status()?;
    Ok(response.json().await?)
}

async fn list_jobs(api_url: &str) -> Result<Vec<JobRecord>> {
    let client = reqwest::Client::new();
    let response = client
        .get(format!("{api_url}/v1/jobs"))
        .send()
        .await?
        .error_for_status()?;
    Ok(response.json().await?)
}
