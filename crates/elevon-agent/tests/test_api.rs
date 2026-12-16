use std::time::Duration;
use std::{collections::HashMap, sync::Arc};

use bollard::query_parameters::ListContainersOptions;
use bollard::{Docker, query_parameters::ListContainersOptionsBuilder};
use elevon_agent::{
    api::{
        db::{AgentDb, models::AuthKey},
        run_api_server,
    },
    cli::ApiArgs,
    config::Config,
    env::ElevonEnv,
};
use elevon_config::ElevonConfig;
use elevon_contracts::deploy::config::AppHealthCheckConfig;
use elevon_contracts::deploy::{
    AppDeployPayload, AppPayload, AppRoutingConfigPayload, AppRoutingPayload, log_stream_events,
};
use elevon_deploy::image::util::{get_build_context, image_reference};
use elevon_deploy::util::get_image_tag;
use http::{HeaderMap, header::AUTHORIZATION};

const API_BASE_URL: &'static str = "http://127.0.0.1";
const API_PORT: u16 = 3333;

const TEST_APP_NAME: &'static str = "test-app";

async fn create_auth_key() -> String {
    let db = AgentDb::new(None).await.unwrap();
    AuthKey::create_key(&mut db.get(), "test").await.unwrap()
}

async fn resolve_headers() -> HeaderMap {
    let auth_key = create_auth_key().await;
    let mut headers = HeaderMap::new();
    headers.insert(AUTHORIZATION, format!("Bearer {auth_key}").parse().unwrap());
    headers
}

fn image_tag() -> String {
    use elevon_deploy::config::Config;

    let path = "../../tests/test_app/config.yml";
    let config = Config::from_file(path).unwrap();
    let context = get_build_context(path, &config.build).unwrap();
    let tag = get_image_tag(&context).unwrap();

    image_reference("localhost:5000", &config.image, &tag)
}

async fn check_server_health() {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if let Ok(response) = reqwest::get(format!("{API_BASE_URL}:{API_PORT}/health")).await {
                if response.status().is_success() {
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    })
    .await
    .expect("API did not become ready");
}

fn container_list_options() -> ListContainersOptions {
    let filters = HashMap::from([("name", vec![format!("{TEST_APP_NAME}-")])]);
    ListContainersOptionsBuilder::new()
        .filters(&filters)
        .build()
}

#[tokio::test]
#[cfg(feature = "heavy_tests")]
async fn test_api() {
    elevon_http::init_cli_logging(false);

    // TODO: Use a tempdir instead of `./devroot`
    let config = Config::from_file("./tests/config_test_1.yml".to_owned()).unwrap();
    ElevonEnv::setup(config).unwrap();

    let env = Arc::new(ElevonEnv::load().unwrap());
    let server_env = Arc::clone(&env);

    let server =
        tokio::spawn(async move { run_api_server(ApiArgs { port: API_PORT }, &server_env).await });

    check_server_health().await;

    let mut proxy = tokio::process::Command::new(env!("CARGO_BIN_EXE_elevon-agent"))
        .arg("proxy")
        .kill_on_drop(true)
        .spawn()
        .unwrap();

    let docker = Docker::connect_with_defaults().unwrap();
    let request_headers = resolve_headers().await;
    let client = reqwest::Client::new();

    test_first_deployment(&client, &request_headers, &docker).await;

    test_redeployment(&client, &request_headers, &docker).await;

    proxy.kill().await.unwrap();
    server.abort();
    let _ = server.await;
}

fn test_app(app_suffix: &str) -> AppDeployPayload {
    AppDeployPayload {
        apps: vec![AppPayload {
            image_ref: image_tag(),
            project: "test".to_string(),
            name: format!("{TEST_APP_NAME}-{app_suffix}"),
            keep_releases: 1,
            role: elevon_contracts::deploy::AppRole::Web,
            routing: Some(AppRoutingPayload {
                domain: "test.com".to_string(),
                path_prefix: None,
                tls: None,
                config: AppRoutingConfigPayload::Server(8000),
            }),
            healthcheck: AppHealthCheckConfig {
                path: Some("/api".to_string()),
                ..Default::default()
            },
            ..Default::default()
        }],
    }
}

async fn deploy_app(client: &reqwest::Client, request_headers: &HeaderMap, app_suffix: &str) {
    let res = client
        .post(format!("{API_BASE_URL}:{API_PORT}/deploy"))
        .headers(request_headers.clone())
        .json(&test_app(app_suffix))
        .send()
        .await
        .unwrap();

    let stream = res.bytes_stream();
    log_stream_events(stream).await.expect("deployment failed");
}

async fn test_first_deployment(
    client: &reqwest::Client,
    request_headers: &HeaderMap,
    docker: &Docker,
) {
    deploy_app(client, request_headers, "1").await;

    let containers = docker
        .list_containers(Some(container_list_options()))
        .await
        .unwrap();

    assert_eq!(containers.len(), 1);

    let server_res = client
        .get(&format!("{API_BASE_URL}:6188/api"))
        .header("Host", "test.com")
        .send()
        .await
        .unwrap();

    assert!(server_res.status().is_success());
}

async fn test_redeployment(client: &reqwest::Client, request_headers: &HeaderMap, docker: &Docker) {
    let before = docker
        .list_containers(Some(container_list_options()))
        .await
        .unwrap();

    assert_eq!(before.len(), 1);
    let old_id = before[0].id.clone().expect("container ID missing");

    deploy_app(client, request_headers, "1").await;

    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let running = docker
                .list_containers(Some(container_list_options()))
                .await
                .unwrap();
            if !running.iter().any(|c| c.id.as_deref() == Some(&old_id)) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .expect("old container did not drain");
}
