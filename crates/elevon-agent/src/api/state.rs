use std::net::{Ipv4Addr, SocketAddr};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use bollard::query_parameters::RemoveContainerOptions;
use elevon_contracts::deploy::config::StaticRoutingConfig;
use elevon_fs::agent::{AgentPath, AppEnvOptions, remove_app_files};
use tokio::sync::RwLock;

use crate::api::db::AgentDb;
use crate::api::db::models::deployment::DeploymentRoutingConfig;
use crate::api::db::models::{Deployment, DeploymentStatus};
use crate::deployment::container::check_containers_on_startup;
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

        state.check_pending_deployments().await?;

        Ok(state)
    }

    async fn check_pending_deployments(&self) -> Result<()> {
        let mut db = self.db.get();
        let pending =
            Deployment::filter(Deployment::fields().status().eq(DeploymentStatus::Pending))
                .include(Deployment::fields().app())
                .exec(&mut db)
                .await?;

        for mut deployment in pending {
            let app_name = deployment.app.get().name.clone();
            let name = format!("{}-{}", app_name, deployment.id);
            let temporary_name = format!("{name}-tmp");

            for container in [name.as_str(), temporary_name.as_str()] {
                let options = RemoveContainerOptions {
                    force: true,
                    ..Default::default()
                };

                match self.docker.remove_container(container, Some(options)).await {
                    Ok(())
                    | Err(bollard::errors::Error::DockerResponseServerError {
                        status_code: 404,
                        ..
                    }) => {}
                    Err(err) => {
                        return Err(err)
                            .context("Failed to remove interrupted deployment container");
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

        for mut deployment in deployments {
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

                    let at_least_one_is_active = replica_infos
                        .iter()
                        .any(|r| r.state == DeploymentStatus::Active);

                    let status = if at_least_one_is_active {
                        DeploymentStatus::Active
                    } else {
                        DeploymentStatus::Drained
                    };

                    let proxy_target = if targets.len() > 0 {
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
                .map(|t| deployment.routing.as_ref().map(|r| r.to_proxy_routing(t)))
                .flatten();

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

    pub async fn drain_interrupted_drains(
        &self,
        deployment: &mut Deployment,
        container_ids: Vec<String>,
    ) -> Result<()> {
        for container_id in container_ids {
            let mut should_skip_removal = false;

            if let Err(err) = self.docker.stop_container(&container_id, None).await {
                if !should_ignore_removal_failure(&err) {
                    tracing::warn!(%err, "Failed to drain a container");
                    bail!("Failed to stop the container");
                } else {
                    should_skip_removal = true;
                }
            }

            if !should_skip_removal
                && let Err(err) = self.docker.remove_container(&container_id, None).await
                && !should_ignore_removal_failure(&err)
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

fn should_ignore_removal_failure(err: &bollard::errors::Error) -> bool {
    match err {
        bollard::errors::Error::DockerResponseServerError {
            status_code,
            message: _,
        } => status_code == &404,
        _ => false,
    }
}
