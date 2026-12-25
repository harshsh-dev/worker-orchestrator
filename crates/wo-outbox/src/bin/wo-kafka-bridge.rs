//! Consumes Kafka topics and submits each message as a task (see `wo_outbox::kafka`).
//! Run several in one consumer group to share the partitions.
//!
//! Env: `KAFKA_BROKERS` (required), `KAFKA_TOPICS` (required, comma-separated), `KAFKA_GROUP`
//! (`wo-bridge`), `BRIDGE_QUEUE` (the topic's name), `BRIDGE_FORMAT` (`payload`: the value is
//! the payload; `task`: the value is a whole task as JSON), `BRIDGE_KEY_AS_CONCURRENCY_KEY`
//! (`true`), `BRIDGE_BATCH` (1000), `ORCH_URL` (`http://localhost:8080`), `API_TOKEN`.
//! `KAFKA_<SETTING>` passes a librdkafka setting, e.g. `KAFKA_SECURITY_PROTOCOL=ssl`.

use wo_outbox::Relay;
use wo_outbox::kafka::{Format, KafkaConfig, KafkaSource};
use wo_sdk::Client;

fn env_or<T: std::str::FromStr>(name: &str, default: T) -> T {
    std::env::var(name)
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(default)
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let _telemetry = wo_telemetry::init("wo-kafka-bridge");
    let brokers = std::env::var("KAFKA_BROKERS").map_err(|_| "set KAFKA_BROKERS")?;
    let topics: Vec<String> = std::env::var("KAFKA_TOPICS")
        .map_err(|_| "set KAFKA_TOPICS")?
        .split(',')
        .map(|t| t.trim().to_owned())
        .filter(|t| !t.is_empty())
        .collect();
    let mut config = KafkaConfig::new(
        brokers,
        env_or("KAFKA_GROUP", "wo-bridge".to_owned()),
        topics,
    );
    config.queue = std::env::var("BRIDGE_QUEUE").ok();
    config.format = match std::env::var("BRIDGE_FORMAT").as_deref() {
        Ok("task") => Format::Task,
        Ok("payload") | Err(_) => Format::Payload,
        Ok(other) => {
            return Err(format!("BRIDGE_FORMAT must be payload or task, not {other}").into());
        }
    };
    config.key_as_concurrency_key = env_or("BRIDGE_KEY_AS_CONCURRENCY_KEY", true);
    let known = ["KAFKA_BROKERS", "KAFKA_TOPICS", "KAFKA_GROUP"];
    for (k, v) in std::env::vars() {
        if let Some(setting) = k.strip_prefix("KAFKA_")
            && !known.contains(&k.as_str())
        {
            config
                .extra
                .push((setting.to_ascii_lowercase().replace('_', "."), v));
        }
    }
    let client = Client::from_env(env_or("ORCH_URL", "http://localhost:8080".to_owned()))?;
    let relay = Relay::new(KafkaSource::new(config)?, client).batch(env_or("BRIDGE_BATCH", 1_000));
    relay
        .run(async {
            let _ = tokio::signal::ctrl_c().await;
            tracing::info!("stopping");
        })
        .await;
    Ok(())
}
