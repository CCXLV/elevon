use elevon_config::ElevonConfig;
use elevon_deploy::{
    cli::BuildArgs,
    config::{Config, registry::RegistryConfig},
    image::{build_image, push_image},
};

const CONFIG_PATH: &str = "../../tests/test_app/config.yml";

fn get_config() -> (Config, RegistryConfig) {
    let config = Config::from_file(CONFIG_PATH).unwrap();

    let registry_config = RegistryConfig {
        server: "localhost:5000".to_string(),
        username: "test".to_string(),
        password: "test".to_string(),
    };

    (config, registry_config)
}

#[tokio::test]
#[cfg(feature = "heavy_tests")]
async fn test_build_and_push_image() {
    let (config, registry_config) = get_config();

    build_image(
        &config.image,
        &registry_config,
        &config.build,
        CONFIG_PATH,
        &BuildArgs::default(),
    )
    .await
    .unwrap();

    push_image(&config.image, &registry_config, &config.build, CONFIG_PATH)
        .await
        .unwrap();
}
