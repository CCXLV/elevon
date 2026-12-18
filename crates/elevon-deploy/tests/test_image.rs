use elevon_config::ElevonConfig;
use elevon_deploy::{
    cli::BuildArgs,
    config::{Config, registry::RegistryConfig},
    image::{build_image, push_image},
};

const SERVER_CONFIG_PATH: &str = "../../tests/test_app/config.yml";
const STATIC_CONFIG_PATH: &str = "../../.elevon/deploy.scripts.yml";

async fn build_and_push(config_path: &str) {
    let config = Config::from_file(config_path).unwrap();

    let registry_config = RegistryConfig {
        server: "localhost:5000".to_string(),
        username: "test".to_string(),
        password: "test".to_string(),
    };

    build_image(
        &config.image,
        &registry_config,
        &config.build,
        config_path,
        &BuildArgs::default(),
    )
    .await
    .unwrap();

    push_image(&config.image, &registry_config, &config.build, config_path)
        .await
        .unwrap();
}

#[tokio::test]
#[cfg(feature = "heavy_tests")]
async fn test_server_app_build_and_push() {
    build_and_push(SERVER_CONFIG_PATH).await;
}

#[tokio::test]
#[cfg(feature = "heavy_tests")]
async fn test_static_app_build_and_push() {
    build_and_push(STATIC_CONFIG_PATH).await;
}
