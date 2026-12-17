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
    AppDeployPayload, AppPayload, AppRole, AppRollback, AppRollbackPayload,
    AppRoutingConfigPayload, AppRoutingPayload, log_stream_events,
};
use elevon_deploy::image::util::{get_build_context, image_reference};
use elevon_deploy::util::get_image_tag;
use http::{HeaderMap, header::AUTHORIZATION};

const API_BASE_URL: &'static str = "http://127.0.0.1";
const API_PORT: u16 = 3333;

const TEST_PROJECT: &'static str = "test-project";
const TEST_APP_NAME: &'static str = "test-app";
const DEPLOYMENT_PREFIX: &'static str = "first";
const SECOND_DEPLOYMENT_PREFIX: &'static str = "v2/first";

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

fn registry_vars() -> HashMap<String, String> {
    let mut vars = HashMap::new();

    vars.insert("REGISTRY_SERVER".to_owned(), "localhost:5000".to_owned());
    vars.insert("REGISTRY_USERNAME".to_owned(), "test".to_owned());
    vars.insert("REGISTRY_PASSWORD".to_owned(), "test".to_owned());

    vars
}

struct TestDeploymentProps {
    docker: bollard::Docker,
    client: reqwest::Client,
    request_headers: HeaderMap,
}

#[tokio::test]
#[cfg(feature = "heavy_tests")]
async fn test_through_api() {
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

    let deployment_props = TestDeploymentProps {
        docker,
        client,
        request_headers,
    };

    test_first_deployment(&deployment_props).await;
    test_redeployment(&deployment_props).await;
    test_second_app_deployment(&deployment_props).await;
    test_second_redeployment(&deployment_props).await;
    test_rollback(&deployment_props).await;

    proxy.kill().await.unwrap();
    server.abort();
    let _ = server.await;
}

fn app_payload(
    project: &str,
    name: &str,
    role: AppRole,
    image_ref: Option<String>,
    routing: Option<AppRoutingPayload>,
    healthcheck_path: Option<&str>,
) -> AppDeployPayload {
    AppDeployPayload {
        apps: vec![AppPayload {
            image_ref: image_ref.unwrap_or(image_tag()),
            project: project.to_owned(),
            name: name.to_owned(),
            keep_releases: 2,
            role,
            routing,
            healthcheck: AppHealthCheckConfig {
                path: healthcheck_path.map(str::to_owned),
                ..Default::default()
            },
            vars: registry_vars(),
            ..Default::default()
        }],
    }
}

async fn deploy_app(
    client: &reqwest::Client,
    request_headers: &HeaderMap,
    payload: &AppDeployPayload,
) {
    let res = client
        .post(format!("{API_BASE_URL}:{API_PORT}/deploy"))
        .headers(request_headers.clone())
        .json(payload)
        .send()
        .await
        .unwrap();

    let stream = res.bytes_stream();
    log_stream_events(stream).await.expect("deployment failed");
}

/// `(1)`
///
/// Deploys a server application
async fn test_first_deployment(props: &TestDeploymentProps) {
    let payload = app_payload(
        TEST_PROJECT,
        &format!("{TEST_APP_NAME}-1"),
        AppRole::Web,
        None,
        Some(AppRoutingPayload {
            domain: "test.com".to_string(),
            path_prefix: None,
            tls: None,
            config: AppRoutingConfigPayload::Server(8000),
        }),
        Some("/api"),
    );

    deploy_app(&props.client, &props.request_headers, &payload).await;

    let containers = props
        .docker
        .list_containers(Some(container_list_options()))
        .await
        .unwrap();

    // assert_eq!(containers.len(), 1);

    let server_res = props
        .client
        .get(&format!("{API_BASE_URL}:6188/api"))
        .header("Host", "test.com")
        .send()
        .await
        .unwrap();

    assert!(server_res.status().is_success());
}

/// Re-deploys `(1)`
async fn test_redeployment(props: &TestDeploymentProps) {
    let payload = app_payload(
        TEST_PROJECT,
        &format!("{TEST_APP_NAME}-1"),
        AppRole::Web,
        None,
        Some(AppRoutingPayload {
            domain: "test.com".to_string(),
            path_prefix: None,
            tls: None,
            config: AppRoutingConfigPayload::Server(8000),
        }),
        Some("/api"),
    );

    let before = props
        .docker
        .list_containers(Some(container_list_options()))
        .await
        .unwrap();

    assert_eq!(before.len(), 1);
    let old_id = before[0].id.clone().expect("container ID missing");

    deploy_app(&props.client, &props.request_headers, &payload).await;

    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let running = props
                .docker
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

    let server_res = props
        .client
        .get(&format!("{API_BASE_URL}:6188/api"))
        .header("Host", "test.com")
        .send()
        .await
        .unwrap();

    assert!(server_res.status().is_success());
}

/// `(2)`
///
/// Deploys the same application as `(1)` on the same domain but on a `path_prefix`.
/// Now there would be two apps running on the same domain only separated with the path prefix.
/// This also checks that both apps are still accessible by sending HTTP requests.
async fn test_second_app_deployment(props: &TestDeploymentProps) {
    let payload = app_payload(
        TEST_PROJECT,
        &format!("{TEST_APP_NAME}-2"),
        AppRole::Web,
        None,
        Some(AppRoutingPayload {
            domain: "test.com".to_string(),
            path_prefix: Some(DEPLOYMENT_PREFIX.to_string()),
            tls: None,
            config: AppRoutingConfigPayload::Server(8000),
        }),
        Some("/api"),
    );

    deploy_app(&props.client, &props.request_headers, &payload).await;

    let containers = props
        .docker
        .list_containers(Some(container_list_options()))
        .await
        .unwrap();

    // assert_eq!(containers.len(), 2);

    let res = props
        .client
        .get(&format!("{API_BASE_URL}:6188/api"))
        .header("Host", "test.com")
        .send()
        .await
        .unwrap();

    assert!(res.status().is_success());

    let res = props
        .client
        .get(&format!("{API_BASE_URL}:6188/{DEPLOYMENT_PREFIX}/api"))
        .header("Host", "test.com")
        .send()
        .await
        .unwrap();

    assert!(res.status().is_success());
}

/// This re-deploys `(2)` but with a different `path_prefix`.
async fn test_second_redeployment(props: &TestDeploymentProps) {
    let payload = app_payload(
        TEST_PROJECT,
        &format!("{TEST_APP_NAME}-2"),
        AppRole::Web,
        None,
        Some(AppRoutingPayload {
            domain: "test.com".to_string(),
            path_prefix: Some(SECOND_DEPLOYMENT_PREFIX.to_string()),
            tls: None,
            config: AppRoutingConfigPayload::Server(8000),
        }),
        Some("/api"),
    );

    deploy_app(&props.client, &props.request_headers, &payload).await;

    let res = props
        .client
        .get(&format!("{API_BASE_URL}:6188/{DEPLOYMENT_PREFIX}/api"))
        .header("Host", "test.com")
        .send()
        .await
        .unwrap();

    // Checking that previosuly deployed app is no longer accessible.
    assert_eq!(res.status(), 404);

    let res = props
        .client
        .get(&format!(
            "{API_BASE_URL}:6188/{SECOND_DEPLOYMENT_PREFIX}/api"
        ))
        .header("Host", "test.com")
        .send()
        .await
        .unwrap();

    assert!(res.status().is_success());
}

async fn test_rollback(props: &TestDeploymentProps) {
    let res = props
        .client
        .get(&format!("{API_BASE_URL}:6188/{DEPLOYMENT_PREFIX}/api"))
        .header("Host", "test.com")
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 404);

    let res = props
        .client
        .get(&format!(
            "{API_BASE_URL}:6188/{SECOND_DEPLOYMENT_PREFIX}/api"
        ))
        .header("Host", "test.com")
        .send()
        .await
        .unwrap();

    assert!(res.status().is_success());

    let payload = AppRollbackPayload {
        deployment_ids: vec![],
        apps: vec![AppRollback {
            project: TEST_PROJECT.to_owned(),
            name: format!("{TEST_APP_NAME}-2"),
        }],
    };

    tokio::time::timeout(Duration::from_secs(50), async {
        loop {
            let res = props
                .client
                .post(format!("{API_BASE_URL}:{API_PORT}/deploy/rollback"))
                .headers(props.request_headers.clone())
                .json(&payload)
                .send()
                .await
                .unwrap()
                .error_for_status()
                .unwrap();

            match log_stream_events(res.bytes_stream()).await {
                Ok(()) => break,
                Err(err) if err.to_string() == "No previous deployment for 'test-app-2'" => {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
                Err(err) => panic!("rollback failed: {err:#}"),
            }
        }
    })
    .await
    .expect("previous deployment did not become available");

    let res = props
        .client
        .get(&format!(
            "{API_BASE_URL}:6188/{SECOND_DEPLOYMENT_PREFIX}/api"
        ))
        .header("Host", "test.com")
        .send()
        .await
        .unwrap();

    assert_eq!(res.status(), 404);

    let res = props
        .client
        .get(&format!("{API_BASE_URL}:6188/{DEPLOYMENT_PREFIX}/api"))
        .header("Host", "test.com")
        .send()
        .await
        .unwrap();

    assert!(res.status().is_success());
}
