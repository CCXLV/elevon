use std::{collections::HashMap, time::Duration};

use elevon_agent::{
    api::{
        db::{AgentDb, models::AuthKey},
        run_api_server,
    },
    cli::ApiArgs,
    config::Config,
    env::ElevonEnv,
};
use elevon_contracts::deploy::{
    AppDeployPayload, AppPayload, AppRoutingConfigPayload, AppRoutingPayload, AppRuntimeOptions,
    config::AppHealthCheckConfig,
};
use http::header::AUTHORIZATION;

const API_BASE_URL: &'static str = "http://127.0.0.1";
const API_PORT: u16 = 3333;

async fn create_auth_key() -> String {
    let db = AgentDb::new(None).await.unwrap();
    let auth_key = AuthKey::create_key(&mut db.get(), "test").await.unwrap();

    auth_key
}

async fn resolve_headers() -> reqwest::header::HeaderMap {
    let auth_key = create_auth_key().await;
    let mut headers = reqwest::header::HeaderMap::new();

    headers.insert(AUTHORIZATION, auth_key.parse().unwrap());

    headers
}

fn deployment_data() -> AppDeployPayload {
    AppDeployPayload {
        apps: vec![AppPayload {
            image_ref: "".to_string(),
            project: "test".to_string(),
            name: "test-app".to_string(),
            keep_releases: 1,
            role: elevon_contracts::deploy::AppRole::Web,
            routing: Some(AppRoutingPayload {
                domain: "test.com".to_string(),
                path_prefix: None,
                tls: None,
                config: AppRoutingConfigPayload::Server(8000),
            }),
            ..Default::default()
        }],
    }
}

#[tokio::test]
#[cfg(feature = "heavy_tests")]
async fn test_api() {
    use elevon_config::ElevonConfig;
    use elevon_contracts::deploy::log_stream_events;

    let config = Config::from_file("./tests/config_test_1.yml".to_owned()).unwrap();
    ElevonEnv::setup(config).unwrap();

    let env = ElevonEnv::load().unwrap();

    let server =
        tokio::spawn(async move { run_api_server(ApiArgs { port: API_PORT }, &env).await });

    check_server_health().await;

    let request_headers = resolve_headers().await;

    let client = reqwest::Client::new();

    let res = client
        .post(format!("{API_BASE_URL}:{API_PORT}/deploy"))
        .headers(request_headers)
        .json(&deployment_data())
        .send()
        .await
        .unwrap();

    let stream = res.bytes_stream();
    let result = log_stream_events(stream).await.unwrap();

    server.abort();
    let _ = server.await;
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
