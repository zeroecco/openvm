use std::{
    collections::BTreeMap,
    fs::{create_dir_all, read, read_dir, rename, write},
    path::{Path, PathBuf},
    sync::Arc,
};

use eyre::{bail, Context, Result};
use sha2::{Digest, Sha256};
use tokio::sync::Mutex;
use tracing::warn;
use uuid::Uuid;

use crate::job::{
    now_unix_secs, ClaimJobRequest, CompleteJobRequest, FailJobRequest, HeartbeatRequest,
    JobRecord, JobSpec, JobStatus, ProofKind,
};

#[derive(Default)]
struct StoreState {
    jobs: BTreeMap<Uuid, JobRecord>,
}

pub struct Store {
    root: PathBuf,
    state: Mutex<StoreState>,
}

impl Store {
    pub async fn open(root: impl Into<PathBuf>) -> Result<Arc<Self>> {
        let root = root.into();
        create_dir_all(root.join("jobs"))?;
        create_dir_all(root.join("cache"))?;
        create_dir_all(root.join("artifacts"))?;

        let mut state = StoreState::default();
        for entry in read_dir(root.join("jobs"))? {
            let entry = entry?;
            if !entry.file_type()?.is_file() {
                continue;
            }
            let path = entry.path();
            if path.extension().and_then(|ext| ext.to_str()) != Some("json") {
                continue;
            }
            let bytes = read(&path)
                .with_context(|| format!("failed reading persisted job {}", path.display()))?;
            let mut job: JobRecord = serde_json::from_slice(&bytes)
                .with_context(|| format!("failed parsing persisted job {}", path.display()))?;
            if matches!(job.status, JobStatus::Running) {
                warn!("requeueing running job {} after api restart", job.id);
                job.status = JobStatus::Queued;
                job.lease_owner = None;
                job.lease_expires_at_unix_secs = None;
                job.updated_at_unix_secs = now_unix_secs();
                job.last_error = Some("requeued after api restart".to_string());
            }
            state.jobs.insert(job.id, job);
        }

        Ok(Arc::new(Self {
            root,
            state: Mutex::new(state),
        }))
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub async fn submit(&self, mut spec: JobSpec) -> Result<JobRecord> {
        let id = Uuid::new_v4();
        self.normalize_submission(id, &mut spec)?;

        let now = now_unix_secs();
        let job = JobRecord {
            id,
            status: JobStatus::Queued,
            spec,
            attempts: 0,
            created_at_unix_secs: now,
            updated_at_unix_secs: now,
            started_at_unix_secs: None,
            finished_at_unix_secs: None,
            lease_owner: None,
            lease_expires_at_unix_secs: None,
            result: None,
            last_error: None,
        };

        let mut state = self.state.lock().await;
        state.jobs.insert(id, job.clone());
        self.persist_job(&job)?;
        Ok(job)
    }

    pub async fn get(&self, id: Uuid) -> Option<JobRecord> {
        self.state.lock().await.jobs.get(&id).cloned()
    }

    pub async fn list(&self) -> Vec<JobRecord> {
        let mut jobs = self
            .state
            .lock()
            .await
            .jobs
            .values()
            .cloned()
            .collect::<Vec<_>>();
        jobs.sort_by_key(|job| job.created_at_unix_secs);
        jobs
    }

    pub async fn claim(&self, request: ClaimJobRequest) -> Result<Option<JobRecord>> {
        let mut state = self.state.lock().await;
        self.requeue_expired_locked(&mut state)?;

        let next_job_id = state
            .jobs
            .values()
            .filter(|job| matches!(job.status, JobStatus::Queued))
            .filter(|job| job.spec.required_worker.matches(request.capability))
            .min_by_key(|job| (job.created_at_unix_secs, job.id))
            .map(|job| job.id);

        let Some(job_id) = next_job_id else {
            return Ok(None);
        };

        let now = now_unix_secs();
        let job = state
            .jobs
            .get_mut(&job_id)
            .expect("job disappeared from store");
        job.status = JobStatus::Running;
        job.attempts += 1;
        job.started_at_unix_secs.get_or_insert(now);
        job.updated_at_unix_secs = now;
        job.finished_at_unix_secs = None;
        job.lease_owner = Some(request.worker_id);
        job.lease_expires_at_unix_secs = Some(now.saturating_add(request.lease_secs));
        job.last_error = None;
        self.persist_job(job)?;
        Ok(Some(job.clone()))
    }

    pub async fn heartbeat(&self, id: Uuid, request: HeartbeatRequest) -> Result<JobRecord> {
        let mut state = self.state.lock().await;
        let job = state
            .jobs
            .get_mut(&id)
            .ok_or_else(|| eyre::eyre!("job {id} not found"))?;
        self.ensure_running_owner(job, &request.worker_id)?;
        job.updated_at_unix_secs = now_unix_secs();
        job.lease_expires_at_unix_secs =
            Some(job.updated_at_unix_secs.saturating_add(request.lease_secs));
        self.persist_job(job)?;
        Ok(job.clone())
    }

    pub async fn complete(&self, id: Uuid, request: CompleteJobRequest) -> Result<JobRecord> {
        let mut state = self.state.lock().await;
        let job = state
            .jobs
            .get_mut(&id)
            .ok_or_else(|| eyre::eyre!("job {id} not found"))?;
        self.ensure_running_owner(job, &request.worker_id)?;
        let now = now_unix_secs();
        job.status = JobStatus::Succeeded;
        job.updated_at_unix_secs = now;
        job.finished_at_unix_secs = Some(now);
        job.lease_owner = None;
        job.lease_expires_at_unix_secs = None;
        job.result = Some(request.result);
        job.last_error = None;
        self.persist_job(job)?;
        Ok(job.clone())
    }

    pub async fn fail(&self, id: Uuid, request: FailJobRequest) -> Result<JobRecord> {
        let mut state = self.state.lock().await;
        let job = state
            .jobs
            .get_mut(&id)
            .ok_or_else(|| eyre::eyre!("job {id} not found"))?;
        self.ensure_running_owner(job, &request.worker_id)?;
        let now = now_unix_secs();
        job.updated_at_unix_secs = now;
        job.lease_owner = None;
        job.lease_expires_at_unix_secs = None;
        job.result = None;
        job.last_error = Some(request.error);

        if job.attempts < job.spec.max_attempts {
            job.status = JobStatus::Queued;
            job.finished_at_unix_secs = None;
        } else {
            job.status = JobStatus::Failed;
            job.finished_at_unix_secs = Some(now);
        }

        self.persist_job(job)?;
        Ok(job.clone())
    }

    pub async fn requeue_expired(&self) -> Result<()> {
        let mut state = self.state.lock().await;
        self.requeue_expired_locked(&mut state)
    }

    fn requeue_expired_locked(&self, state: &mut StoreState) -> Result<()> {
        let now = now_unix_secs();
        let expired = state
            .jobs
            .values()
            .filter(|job| {
                matches!(job.status, JobStatus::Running)
                    && job
                        .lease_expires_at_unix_secs
                        .is_some_and(|expires_at| expires_at <= now)
            })
            .map(|job| job.id)
            .collect::<Vec<_>>();

        for job_id in expired {
            let job = state
                .jobs
                .get_mut(&job_id)
                .expect("expired job disappeared");
            job.status = JobStatus::Queued;
            job.updated_at_unix_secs = now;
            job.lease_owner = None;
            job.lease_expires_at_unix_secs = None;
            job.last_error = Some("worker lease expired; requeued".to_string());
            self.persist_job(job)?;
        }

        Ok(())
    }

    fn ensure_running_owner(&self, job: &JobRecord, worker_id: &str) -> Result<()> {
        if !matches!(job.status, JobStatus::Running) {
            bail!("job {} is not running", job.id);
        }
        if job.lease_owner.as_deref() != Some(worker_id) {
            bail!("job {} is owned by another worker", job.id);
        }
        Ok(())
    }

    fn normalize_submission(&self, id: Uuid, spec: &mut JobSpec) -> Result<()> {
        if !spec.exe_path.exists() {
            bail!(
                "executable path does not exist: {}",
                spec.exe_path.display()
            );
        }
        if !spec.openvm_toml_path.exists() {
            bail!(
                "openvm.toml path does not exist: {}",
                spec.openvm_toml_path.display()
            );
        }
        if spec.max_attempts == 0 {
            bail!("max_attempts must be at least 1");
        }

        spec.exe_path = spec
            .exe_path
            .canonicalize()
            .unwrap_or_else(|_| spec.exe_path.clone());
        spec.openvm_toml_path = spec
            .openvm_toml_path
            .canonicalize()
            .unwrap_or_else(|_| spec.openvm_toml_path.clone());

        let config_bytes = read(&spec.openvm_toml_path)?;
        let config_hash = hex::encode(Sha256::digest(config_bytes));
        let artifacts_dir = self.root.join("artifacts").join(id.to_string());

        if spec.output_path.is_none() {
            let file_name = match spec.kind {
                ProofKind::App => "app.proof",
                ProofKind::Stark => "stark.proof.json",
            };
            spec.output_path = Some(artifacts_dir.join(file_name));
        }

        if spec.app_pk_path.is_none() {
            spec.app_pk_path = Some(
                self.root
                    .join("cache")
                    .join("app")
                    .join(config_hash)
                    .join("app.pk"),
            );
        }

        if matches!(spec.kind, ProofKind::Stark) && spec.agg_pk_path.is_none() {
            spec.agg_pk_path = Some(self.root.join("cache").join("agg").join("agg_stark.pk"));
        }

        Ok(())
    }

    fn persist_job(&self, job: &JobRecord) -> Result<()> {
        let path = self.job_path(job.id);
        if let Some(parent) = path.parent() {
            create_dir_all(parent)?;
        }

        let tmp_path = path.with_extension("json.tmp");
        let bytes = serde_json::to_vec_pretty(job)?;
        write(&tmp_path, bytes)?;
        rename(&tmp_path, &path)?;
        Ok(())
    }

    fn job_path(&self, id: Uuid) -> PathBuf {
        self.root.join("jobs").join(format!("{id}.json"))
    }
}

#[cfg(test)]
mod tests {
    use tempfile::tempdir;

    use super::Store;
    use crate::job::{
        ClaimJobRequest, CompleteJobRequest, JobResult, JobSpec, JobStatus, ProofKind,
        WorkerCapability,
    };

    fn sample_spec(root: &std::path::Path) -> JobSpec {
        let exe = root.join("program.vmexe");
        let config = root.join("openvm.toml");
        std::fs::write(&exe, b"placeholder").unwrap();
        std::fs::write(&config, "app_vm_config = {}").unwrap();

        JobSpec {
            kind: ProofKind::Stark,
            exe_path: exe,
            openvm_toml_path: config,
            stdin: Vec::new(),
            required_worker: WorkerCapability::Gpu,
            output_path: None,
            app_pk_path: None,
            agg_pk_path: None,
            aggregation_tree: None,
            max_attempts: 2,
        }
    }

    #[tokio::test]
    async fn claim_complete_round_trip() {
        let dir = tempdir().unwrap();
        let store = Store::open(dir.path()).await.unwrap();
        let job = store.submit(sample_spec(dir.path())).await.unwrap();

        assert!(job.spec.output_path.is_some());
        assert!(job.spec.app_pk_path.is_some());
        assert!(job.spec.agg_pk_path.is_some());

        let claimed = store
            .claim(ClaimJobRequest {
                worker_id: "worker-0".to_string(),
                capability: WorkerCapability::Gpu,
                lease_secs: 60,
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claimed.status, JobStatus::Running);

        let completed = store
            .complete(
                claimed.id,
                CompleteJobRequest {
                    worker_id: "worker-0".to_string(),
                    result: JobResult {
                        proof_path: claimed.spec.output_path.clone().unwrap(),
                        app_exe_commit: "exe".to_string(),
                        app_vm_commit: "vm".to_string(),
                    },
                },
            )
            .await
            .unwrap();
        assert_eq!(completed.status, JobStatus::Succeeded);
        assert!(completed.result.is_some());
    }

    #[tokio::test]
    async fn expired_lease_requeues_job() {
        let dir = tempdir().unwrap();
        let store = Store::open(dir.path()).await.unwrap();
        store.submit(sample_spec(dir.path())).await.unwrap();

        let claimed = store
            .claim(ClaimJobRequest {
                worker_id: "worker-0".to_string(),
                capability: WorkerCapability::Gpu,
                lease_secs: 0,
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(claimed.status, JobStatus::Running);

        store.requeue_expired().await.unwrap();
        let job = store.get(claimed.id).await.unwrap();
        assert_eq!(job.status, JobStatus::Queued);
    }
}
