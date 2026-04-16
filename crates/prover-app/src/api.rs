use std::{net::SocketAddr, sync::Arc, time::Duration};

use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::{IntoResponse, Response},
    routing::{get, post},
    Json, Router,
};
use eyre::Result;
use serde::Serialize;
use tokio::net::TcpListener;
use tracing::error;
use uuid::Uuid;

use crate::{
    job::{
        ClaimJobRequest, CompleteJobRequest, FailJobRequest, HeartbeatRequest, JobRecord, JobSpec,
        SubmitJobResponse,
    },
    store::Store,
};

#[derive(Clone)]
struct ApiState {
    store: Arc<Store>,
}

#[derive(Debug, Serialize)]
struct ApiErrorBody {
    error: String,
}

struct ApiError(eyre::Report);

impl<E> From<E> for ApiError
where
    E: Into<eyre::Report>,
{
    fn from(value: E) -> Self {
        Self(value.into())
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        (
            StatusCode::BAD_REQUEST,
            Json(ApiErrorBody {
                error: self.0.to_string(),
            }),
        )
            .into_response()
    }
}

pub async fn run(
    bind_addr: SocketAddr,
    state_dir: std::path::PathBuf,
    requeue_interval: Duration,
) -> Result<()> {
    let store = Store::open(state_dir).await?;
    let state = ApiState {
        store: store.clone(),
    };

    tokio::spawn(async move {
        loop {
            tokio::time::sleep(requeue_interval).await;
            if let Err(err) = store.requeue_expired().await {
                error!("failed requeueing expired jobs: {err}");
            }
        }
    });

    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/v1/jobs", post(submit_job).get(list_jobs))
        .route("/v1/jobs/{id}", get(get_job))
        .route("/v1/internal/claim", post(claim_job))
        .route("/v1/internal/jobs/{id}/heartbeat", post(heartbeat_job))
        .route("/v1/internal/jobs/{id}/complete", post(complete_job))
        .route("/v1/internal/jobs/{id}/fail", post(fail_job))
        .with_state(state);

    let listener = TcpListener::bind(bind_addr).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

async fn healthz() -> &'static str {
    "ok"
}

async fn submit_job(
    State(state): State<ApiState>,
    Json(spec): Json<JobSpec>,
) -> Result<Json<SubmitJobResponse>, ApiError> {
    let job = state.store.submit(spec).await?;
    Ok(Json(SubmitJobResponse { job }))
}

async fn list_jobs(State(state): State<ApiState>) -> Json<Vec<JobRecord>> {
    Json(state.store.list().await)
}

async fn get_job(
    State(state): State<ApiState>,
    Path(id): Path<Uuid>,
) -> Result<Json<JobRecord>, ApiError> {
    let job = state
        .store
        .get(id)
        .await
        .ok_or_else(|| eyre::eyre!("job {id} not found"))?;
    Ok(Json(job))
}

async fn claim_job(
    State(state): State<ApiState>,
    Json(request): Json<ClaimJobRequest>,
) -> Result<impl IntoResponse, ApiError> {
    match state.store.claim(request).await? {
        Some(job) => Ok((StatusCode::OK, Json(job)).into_response()),
        None => Ok(StatusCode::NO_CONTENT.into_response()),
    }
}

async fn heartbeat_job(
    State(state): State<ApiState>,
    Path(id): Path<Uuid>,
    Json(request): Json<HeartbeatRequest>,
) -> Result<Json<JobRecord>, ApiError> {
    Ok(Json(state.store.heartbeat(id, request).await?))
}

async fn complete_job(
    State(state): State<ApiState>,
    Path(id): Path<Uuid>,
    Json(request): Json<CompleteJobRequest>,
) -> Result<Json<JobRecord>, ApiError> {
    Ok(Json(state.store.complete(id, request).await?))
}

async fn fail_job(
    State(state): State<ApiState>,
    Path(id): Path<Uuid>,
    Json(request): Json<FailJobRequest>,
) -> Result<Json<JobRecord>, ApiError> {
    Ok(Json(state.store.fail(id, request).await?))
}
