pub mod archive;
pub mod audit;
pub mod bridge;
pub mod collector;
pub mod config;
pub mod config_history;
pub mod delivery;
pub mod dispatcher;
pub mod download;
pub mod fleet;
pub mod footprint;
pub mod hub;
pub mod interaction;
pub mod manage;
pub mod mcp_slack;
pub mod routing;
pub mod rules;
pub mod secrets;
pub mod server;
pub mod shell;
pub mod slack;
pub mod ssh;
pub mod storage_box;
pub mod store;
pub mod stub;
#[cfg(test)]
mod testutil;
pub mod verb_adapters;

pub fn init_logging() -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    let filter = tracing_subscriber::EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info"));
    tracing_subscriber::fmt::Subscriber::builder()
        .with_env_filter(filter)
        .try_init()
}
