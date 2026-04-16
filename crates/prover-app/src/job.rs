use std::path::PathBuf;

use openvm_sdk::config::AggregationTreeConfig;
use serde::{Deserialize, Serialize};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum ProofKind {
    App,
    #[default]
    Stark,
}

#[derive(Clone, Copy, Debug, Default, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WorkerCapability {
    Cpu,
    Gpu,
    #[default]
    Any,
}

impl WorkerCapability {
    pub fn matches(self, worker: WorkerCapability) -> bool {
        matches!(self, WorkerCapability::Any)
            || matches!(worker, WorkerCapability::Any)
            || self == worker
    }
}

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum StdInChunk {
    Bytes { hex: String },
    Fields { values: Vec<String> },
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct JobSpec {
    pub kind: ProofKind,
    pub exe_path: PathBuf,
    pub openvm_toml_path: PathBuf,
    #[serde(default)]
    pub stdin: Vec<StdInChunk>,
    #[serde(default)]
    pub required_worker: WorkerCapability,
    pub output_path: Option<PathBuf>,
    pub app_pk_path: Option<PathBuf>,
    pub agg_pk_path: Option<PathBuf>,
    pub aggregation_tree: Option<AggregationTreeConfig>,
    #[serde(default = "default_max_attempts")]
    pub max_attempts: u32,
}

fn default_max_attempts() -> u32 {
    1
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Queued,
    Running,
    Succeeded,
    Failed,
    Canceled,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct JobResult {
    pub proof_path: PathBuf,
    pub app_exe_commit: String,
    pub app_vm_commit: String,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct JobRecord {
    pub id: Uuid,
    pub status: JobStatus,
    pub spec: JobSpec,
    pub attempts: u32,
    pub created_at_unix_secs: u64,
    pub updated_at_unix_secs: u64,
    pub started_at_unix_secs: Option<u64>,
    pub finished_at_unix_secs: Option<u64>,
    pub lease_owner: Option<String>,
    pub lease_expires_at_unix_secs: Option<u64>,
    pub result: Option<JobResult>,
    pub last_error: Option<String>,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct SubmitJobResponse {
    pub job: JobRecord,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ClaimJobRequest {
    pub worker_id: String,
    pub capability: WorkerCapability,
    pub lease_secs: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct HeartbeatRequest {
    pub worker_id: String,
    pub lease_secs: u64,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CompleteJobRequest {
    pub worker_id: String,
    pub result: JobResult,
}

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct FailJobRequest {
    pub worker_id: String,
    pub error: String,
}

pub fn now_unix_secs() -> u64 {
    use std::time::{SystemTime, UNIX_EPOCH};

    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("system clock before unix epoch")
        .as_secs()
}
