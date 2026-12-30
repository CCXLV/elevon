use axum::{
    Json, Router,
    extract::{Path, State},
    middleware,
    response::Result,
    routing::{get, post},
};
use elevon_contracts::deploy::{AppDeployPayload, AppRollbackPayload, AppRoutingConfigTrait};
use elevon_http::error::{AppError, AppJson};
use reqwest::StatusCode;

use crate::{
    api::{
        db::models::{AuthKey, Deployment, DeploymentStatus},
        middleware::require_unix_socket,
        state::SharedApiState,
        stream::{StreamResponse, lock_action, spawn_streaming_task},
    },
    deployment::{
        DeploymentService,
        container::{check_containers_on_startup, deployment_lock},
    },
    proxy::types::DeployAppData,
    socket::{Socket, SocketType},
};

pub fn router() -> Router<SharedApiState> {
    let local_router = Router::new()
        .route("/deployments/load", get(local_deployments_load))
        .route("/drain/{deployment_id}", post(local_drain_app))
        .route_layer(middleware::from_fn(require_unix_socket));

    Router::new()
        .route("/", post(deploy))
        .route("/rollback", post(rollback))
        .nest("/local", local_router)
}

async fn deploy(
    _: AuthKey,
    State(state): State<SharedApiState>,
    Json(payload): Json<AppDeployPayload>,
) -> StreamResponse {
    spawn_streaming_task(move |tx| async move {
        let _lock_file = lock_action()?;
        let service = DeploymentService::new(
            std::sync::Arc::new(state.docker.clone()),
            state.db.get(),
            std::sync::Arc::new(Socket::new(SocketType::Proxy, false)?),
        );
        service.deploy(tx, payload.apps).await
    })
}

async fn rollback(
    _: AuthKey,
    State(state): State<SharedApiState>,
    Json(payload): Json<AppRollbackPayload>,
) -> Result<StreamResponse, AppError> {
    if !payload.apps.is_empty() && !payload.deployment_ids.is_empty() {
        return Err(AppError::client(
            StatusCode::BAD_REQUEST,
            "bad_request",
            "Both apps and deployment IDs can't be passed",
        ));
    }

    Ok(spawn_streaming_task(move |tx| async move {
        let _lock_file = lock_action()?;
        let service = DeploymentService::new(
            std::sync::Arc::new(state.docker.clone()),
            state.db.get(),
            std::sync::Arc::new(Socket::new(SocketType::Proxy, false)?),
        );
        service.rollback(tx, payload).await
    }))
}

async fn local_deployments_load(
    State(state): State<SharedApiState>,
) -> Result<AppJson<Vec<DeployAppData>>, AppError> {
    let result = state.get_running_deployments().await?;
    Ok(AppJson(result))
}

async fn local_drain_app(
    State(state): State<SharedApiState>,
    Path(deployment_id): Path<uuid::Uuid>,
) -> Result<(), AppError> {
    let lock = deployment_lock(deployment_id).await;
    let _guard = lock.lock().await;

    let deployment = Deployment::filter_by_id(deployment_id)
        .include(Deployment::fields().routing())
        .first()
        .exec(&mut state.db.get())
        .await?;

    let Some(mut deployment) = deployment else {
        return Err(AppError::client(
            StatusCode::NOT_FOUND,
            "deployment_not_found",
            "Deployment not found",
        ));
    };

    if !matches!(
        deployment.status,
        DeploymentStatus::Draining | DeploymentStatus::Drained
    ) {
        return Err(AppError::client(
            StatusCode::BAD_REQUEST,
            "invalid_deployment_status",
            "Deployment must be draining or drained",
        ));
    }

    let internal_port = deployment.routing.as_ref().and_then(|r| r.config.port());

    let replica_infos =
        check_containers_on_startup(&state.docker, &deployment_id.to_string(), internal_port)
            .await?;

    state
        .drain_interrupted_drains(
            &mut deployment,
            replica_infos
                .iter()
                .map(|r| r.container_id.clone())
                .collect(),
        )
        .await?;

    Ok(())
}
