use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use elevon_contracts::deploy::AppRoutingConfigTrait;
use elevon_contracts::deploy::config::StaticRoutingConfig;
use elevon_fs::agent::{AgentPath, AppEnvOptions, remove_app_files};
use tokio::sync::RwLock;

use crate::api::db::AgentDb;
use crate::api::db::models::deployment::DeploymentRoutingConfig;
use crate::api::db::models::{Deployment, DeploymentStatus};
use crate::deployment::container::{
    check_containers_on_startup, deployment_lock, find_containers_by_label, remove_container,
    resolve_temp_container_name, should_ignore_docker_failure,
};
use crate::env::ElevonEnv;
use crate::proxy::types::{DeployAppData, ProxyTarget};
use crate::socket::{Socket, SocketType};

pub type SharedApiState = Arc<ApiState>;

pub struct ApiState {
    pub db: AgentDb,
    pub docker: bollard::Docker,
    pub env: RwLock<ElevonEnv>,
    pub proxy_socket: Socket,
}

impl ApiState {
    pub async fn new(env: &ElevonEnv) -> Result<Self> {
        let db = AgentDb::new(env.turso_remote_url.as_deref()).await?;
        let docker = bollard::Docker::connect_with_defaults()?;
        let env = RwLock::new(env.clone());

        let proxy_socket = Socket::new(SocketType::Proxy, false)?;

        let state = Self {
            db,
            docker,
            env,
            proxy_socket,
        };

        state.remove_pending_deployments().await?;

        Ok(state)
    }

    async fn remove_pending_deployments(&self) -> Result<()> {
        let mut db = self.db.get();
        let deployments =
            Deployment::filter(Deployment::fields().status().eq(DeploymentStatus::Pending))
                .include(Deployment::fields().app())
                .exec(&mut db)
                .await?;

        for mut deployment in deployments {
            let is_static_app = deployment
                .routing
                .as_ref()
                .is_some_and(|r| r.config.static_config().is_some());

            if is_static_app {
                let container_name = resolve_temp_container_name(
                    &deployment.app.get().name,
                    &deployment.id.to_string(),
                );
                if let Err(err) = remove_container(&self.docker, &container_name).await
                    && !should_ignore_docker_failure(&err)
                {
                    bail!("Failed to remove interrupted deployment container: {err}");
                }
            } else {
                let containers =
                    find_containers_by_label(&self.docker, &deployment.id.to_string()).await?;

                let mut futures = Vec::new();
                let mut container_ids = Vec::new();

                for container in containers {
                    let Some(container_id) = container.id else {
                        bail!(
                            "Pending deployment {} has a container without an ID",
                            deployment.id
                        );
                    };

                    let docker = self.docker.clone();
                    container_ids.push(container_id.clone());
                    futures.push(async move { remove_container(&docker, &container_id).await });
                }

                let results = futures_util::future::join_all(futures).await;
                for (container_id, result) in container_ids.iter().zip(results) {
                    if let Err(err) = result
                        && !should_ignore_docker_failure(&err)
                    {
                        bail!("Failed to remove pending container {container_id}: {err}");
                    }
                }
            }

            let app_id = deployment.app_id.to_string();
            let deployment_id = deployment.id.to_string();
            let dir = AgentPath::AppDeploymentDir(app_id.clone(), deployment_id.clone()).resolve();
            if dir.exists() {
                remove_app_files(AppEnvOptions::app(app_id, deployment_id))
                    .context("Failed to remove interrupted deployment files")?;
            }

            deployment
                .update()
                .status(DeploymentStatus::Failed)
                .exec(&mut db)
                .await?;
        }

        // This is kind of redundant in a way but also makes sense.
        // When proxy starts it calls `local_deployments_load` which also calls the same function.
        // So during a fresh start it gets called twice, but if the api gets restarted then,
        // its not called until the proxy also gets restarted. So calling this here just makes sure
        // on each part of the agent restart any interrupted drains are cleaned up.
        self.get_running_deployments().await?;

        Ok(())
    }

    pub async fn get_running_deployments(&self) -> Result<Vec<DeployAppData>> {
        let mut db = self.db.get();

        let deployments = Deployment::filter(
            Deployment::fields()
                .status()
                .eq(DeploymentStatus::Active)
                // Include interrupted drains that may still need container cleanup
                .or(Deployment::fields().status().eq(DeploymentStatus::Drained))
                .or(Deployment::fields().status().eq(DeploymentStatus::Draining)),
        )
        .include(Deployment::fields().app())
        .exec(&mut db)
        .await?;

        let mut apps: Vec<DeployAppData> = Vec::new();

        for deployment in deployments {
            let lock = deployment_lock(deployment.id).await;
            let _guard = lock.lock().await;

            // re-fetch after locking in case the status changed
            let Some(mut deployment) = Deployment::filter_by_id(deployment.id)
                .include(Deployment::fields().app())
                .first()
                .exec(&mut db)
                .await?
            else {
                continue;
            };

            if !matches!(
                deployment.status,
                DeploymentStatus::Active | DeploymentStatus::Draining | DeploymentStatus::Drained
            ) {
                continue;
            }

            let deployment_id = deployment.id.to_string();

            let static_routing_config = deployment.routing.as_ref().and_then(|r| match &r.config {
                DeploymentRoutingConfig::StaticRouting(config) => Some(config),
                _ => None,
            });

            let mut container_ids: Vec<String> = Vec::new();

            let (deployment_status, proxy_target) = match static_routing_config {
                Some(static_config) => (
                    deployment.status.clone(),
                    Some(ProxyTarget::Static(StaticRoutingConfig::from(
                        static_config.clone(),
                    ))),
                ),
                None => {
                    let internal_port = deployment.routing.as_ref().and_then(|r| match &r.config {
                        DeploymentRoutingConfig::ServerRouting(server_config) => {
                            Some(server_config.internal_port)
                        }
                        _ => None,
                    });

                    let replica_infos =
                        check_containers_on_startup(&self.docker, &deployment_id, internal_port)
                            .await?;

                    let mut targets: Vec<SocketAddr> = Vec::new();

                    for (index, replica) in replica_infos.iter().enumerate() {
                        if replica.state != DeploymentStatus::Active {
                            tracing::warn!(%deployment_id, "Replica {} is not running, state: {}", index+1, replica.state);
                        } else {
                            if let Some(exposed_port) = replica.exposed_port {
                                targets.push(SocketAddr::new(
                                    std::net::IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)),
                                    exposed_port,
                                ));
                            }
                        }

                        container_ids.push(replica.container_id.clone());
                    }

                    // TODO: In case of a replica being stopped, 
                    // starting the container should be tried.
                    
                    let at_least_one_is_active = replica_infos
                        .iter()
                        .any(|r| r.state == DeploymentStatus::Active);

                    let status = if at_least_one_is_active {
                        DeploymentStatus::Active
                    } else {
                        DeploymentStatus::Drained
                    };

                    let proxy_target = if !targets.is_empty() {
                        Some(ProxyTarget::Server(targets))
                    } else {
                        None
                    };

                    (status, proxy_target)
                }
            };

            if deployment.status != DeploymentStatus::Active {
                self.drain_interrupted_drains(&mut deployment, container_ids)
                    .await?;
                tracing::info!(%deployment_id, "Finished cleaning up an interrupted drain");
                continue;
            }

            if deployment_status != DeploymentStatus::Active {
                tracing::warn!(
                    %deployment_id,
                    %deployment_status,
                    "Found an active deployment with non-running container, skipping..."
                );

                deployment
                    .update()
                    .status(deployment_status)
                    .exec(&mut db)
                    .await?;

                continue;
            }

            let proxy_routing = proxy_target
                .and_then(|t| deployment.routing.as_ref().map(|r| r.to_proxy_routing(t)));

            let route_config = DeployAppData {
                app_id: deployment.app_id.to_string(),
                deployment_id,
                status: deployment_status,
                routing: proxy_routing,
            };

            apps.push(route_config);
        }

        Ok(apps)
    }

    /// The caller must hold the deployment lock.
    pub async fn drain_interrupted_drains(
        &self,
        deployment: &mut Deployment,
        container_ids: Vec<String>,
    ) -> Result<()> {
        for container_id in container_ids {
            let mut should_skip_removal = false;

            if let Err(err) = remove_container(&self.docker, &container_id).await {
                if !should_ignore_docker_failure(&err) {
                    tracing::warn!(%err, "Failed to drain a container");
                    bail!("Failed to stop the container");
                } else {
                    should_skip_removal = true;
                }
            }

            if !should_skip_removal
                && let Err(err) = remove_container(&self.docker, &container_id).await
                && !should_ignore_docker_failure(&err)
            {
                tracing::warn!(%err, "Failed to remove container");
                bail!("Failed to remove the container");
            }
        }

        // Currently we are only syncing the status, meaning
        // if it were meant to be pruned, it will be pruned in the next deployment cycle.
        deployment
            .update()
            .status(DeploymentStatus::Drained)
            .exec(&mut self.db.get())
            .await?;

        Ok(())
    }
}
