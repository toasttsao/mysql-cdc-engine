mod checkpoint;
mod config;
mod converter;
mod engine;
mod gtid;
mod schema;
mod sink;
mod sink_clickhouse;
mod sink_mongo;
mod sink_mysql;

use config::AppConfig;

#[tokio::main]
async fn main() {
    env_logger::Builder::from_env(env_logger::Env::default().default_filter_or("info")).init();

    let config_path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "config.toml".to_string());

    let config = match AppConfig::load(&config_path) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("failed to load config '{config_path}': {e}");
            std::process::exit(1);
        }
    };

    log::info!("mysql-cdc-engine starting (config: {config_path})");
    let mut engine = engine::CdcEngine::new(config).await;
    engine.run().await;
    log::info!("mysql-cdc-engine stopped");
}