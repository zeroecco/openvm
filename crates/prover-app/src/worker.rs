use std::time::Duration;

use eyre::{Context, Result};
use reqwest::{Client, StatusCode};
use tokio::{sync::watch, task::JoinHandle};
use tracing::{info, warn};
use uuid::Uuid;

use crate::{
    job::{
        ClaimJobRequest, CompleteJobRequest, FailJobRequest, HeartbeatRequest, JobRecord,
        WorkerCapability,
    },
    proof::execute_job,
};

pub struct AgentConfig {
    pub api_url: String,
    pub worker_id: String,
    pub capability: WorkerCapability,
    pub lease_secs: u64,
    pub poll_interval: Duration,
    pub max_jobs: Option<usize>,
}

pub async fn run(config: AgentConfig) -> Result<()> {
    let client = Client::builder().build()?;
    let mut processed = 0usize;

    loop {
        if config.max_jobs.is_some_and(|limit| processed >= limit) {
            return Ok(());
        }

        let Some(job) = claim_job(&client, &config).await? else {
            tokio::time::sleep(config.poll_interval).await;
            continue;
        };

        info!("worker {} claimed job {}", config.worker_id, job.id);
        process_job(&client, &config, job).await?;
        processed += 1;
    }
}

async fn process_job(client: &Client, config: &AgentConfig, job: JobRecord) -> Result<()> {
    let (stop_tx, stop_rx) = watch::channel(false);
    let heartbeat = spawn_heartbeat(
        client.clone(),
        config.api_url.clone(),
        config.worker_id.clone(),
        job.id,
        config.lease_secs,
        stop_rx,
    );

    let spec = job.spec.clone();
    let result = tokio::task::spawn_blocking(move || execute_job(&spec))
        .await
        .context("proof task panicked or was cancelled")?;

    let _ = stop_tx.send(true);
    heartbeat.await.ok();

    match result {
        Ok(result) => {
            complete_job(client, &config.api_url, job.id, &config.worker_id, result).await?;
            info!("worker {} completed job {}", config.worker_id, job.id);
        }
        Err(err) => {
            fail_job(
                client,
                &config.api_url,
                job.id,
                &config.worker_id,
                err.to_string(),
            )
            .await?;
            warn!("worker {} failed job {}: {err}", config.worker_id, job.id);
        }
    }

    Ok(())
}

fn spawn_heartbeat(
    client: Client,
    api_url: String,
    worker_id: String,
    job_id: Uuid,
    lease_secs: u64,
    mut stop_rx: watch::Receiver<bool>,
) -> JoinHandle<()> {
    let interval = Duration::from_secs(lease_secs.saturating_div(3).max(5));
    tokio::spawn(async move {
        loop {
            tokio::select! {
                _ = tokio::time::sleep(interval) => {
                    let request = HeartbeatRequest {
                        worker_id: worker_id.clone(),
                        lease_secs,
                    };
                    let url = format!("{api_url}/v1/internal/jobs/{job_id}/heartbeat");
                    match client.post(url).json(&request).send().await {
                        Ok(response) if response.status().is_success() => {}
                        Ok(response) => warn!("heartbeat for job {job_id} returned {}", response.status()),
                        Err(err) => warn!("heartbeat for job {job_id} failed: {err}"),
                    }
                }
                changed = stop_rx.changed() => {
                    if changed.is_err() || *stop_rx.borrow() {
                        break;
                    }
                }
            }
        }
    })
}

async fn claim_job(client: &Client, config: &AgentConfig) -> Result<Option<JobRecord>> {
    let request = ClaimJobRequest {
        worker_id: config.worker_id.clone(),
        capability: config.capability,
        lease_secs: config.lease_secs,
    };
    let response = client
        .post(format!("{}/v1/internal/claim", config.api_url))
        .json(&request)
        .send()
        .await?;

    if response.status() == StatusCode::NO_CONTENT {
        return Ok(None);
    }

    let response = response.error_for_status()?;
    Ok(Some(response.json().await?))
}

async fn complete_job(
    client: &Client,
    api_url: &str,
    job_id: Uuid,
    worker_id: &str,
    result: crate::job::JobResult,
) -> Result<()> {
    let request = CompleteJobRequest {
        worker_id: worker_id.to_string(),
        result,
    };
    client
        .post(format!("{api_url}/v1/internal/jobs/{job_id}/complete"))
        .json(&request)
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}

async fn fail_job(
    client: &Client,
    api_url: &str,
    job_id: Uuid,
    worker_id: &str,
    error: String,
) -> Result<()> {
    let request = FailJobRequest {
        worker_id: worker_id.to_string(),
        error,
    };
    client
        .post(format!("{api_url}/v1/internal/jobs/{job_id}/fail"))
        .json(&request)
        .send()
        .await?
        .error_for_status()?;
    Ok(())
}
