//! The Kafka bridge with real processes: messages of 20 keys on 4 partitions, two bridges in
//! one consumer group, one killed now and then. Each message runs once, and the messages of
//! a key run in order. Needs the `kafka` feature; skipped unless `KAFKA_BROKERS` is set.
#![cfg(all(unix, feature = "kafka"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]

use std::collections::HashMap;
use std::process::{Child, Command, Stdio};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use rdkafka::ClientConfig;
use rdkafka::admin::{AdminClient, AdminOptions, NewTopic, TopicReplication};
use rdkafka::client::DefaultClientContext;
use rdkafka::producer::{FutureProducer, FutureRecord};
use serde_json::{Value, json};
use wo_core::{QueueConfig, Scheduler};
use wo_sdk::{Client, Handler, HandlerError, TaskContext, Worker, WorkerConfig};
use wo_server::{api, state::AppState};

const MESSAGES: i64 = 4_000;

async fn orchestrator() -> String {
    let state = AppState::in_memory(Scheduler::new(
        QueueConfig::default(),
        Duration::from_secs(600),
    ))
    .unwrap();
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let app = api::router(Arc::clone(&state));
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_millis(20)).await;
            state.tick();
        }
    });
    format!("http://{addr}")
}

#[derive(Default)]
struct Seen {
    runs: Mutex<HashMap<i64, u32>>,
    per_key: Mutex<HashMap<String, Vec<i64>>>,
}

struct Record(Arc<Seen>);

impl Handler for Record {
    async fn handle(&self, ctx: TaskContext) -> Result<Value, HandlerError> {
        let n = ctx.payload["order"].as_i64().unwrap();
        let key = ctx.payload["key"].as_str().unwrap().to_owned();
        *self.0.runs.lock().unwrap().entry(n).or_default() += 1;
        self.0
            .per_key
            .lock()
            .unwrap()
            .entry(key)
            .or_default()
            .push(n);
        tokio::time::sleep(Duration::from_millis(1)).await;
        Ok(json!(n))
    }
}

struct Proc(Child);

impl Drop for Proc {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn bridge(brokers: &str, topic: &str, orch: &str) -> Proc {
    Proc(
        Command::new(env!("CARGO_BIN_EXE_wo-kafka-bridge"))
            .env("KAFKA_BROKERS", brokers)
            .env("KAFKA_TOPICS", topic)
            .env("KAFKA_GROUP", format!("{topic}-group"))
            // A killed member's partitions move after this long.
            .env("KAFKA_SESSION_TIMEOUT_MS", "6000")
            .env("KAFKA_HEARTBEAT_INTERVAL_MS", "500")
            .env("BRIDGE_BATCH", "100")
            .env("ORCH_URL", orch)
            .env("RUST_LOG", "warn")
            .env_remove("API_TOKEN")
            .env_remove("OTEL_EXPORTER_OTLP_ENDPOINT")
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .spawn()
            .unwrap(),
    )
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_bridge_runs_each_message_once_in_key_order() {
    let Ok(brokers) = std::env::var("KAFKA_BROKERS") else {
        eprintln!("skipped: KAFKA_BROKERS not set");
        return;
    };
    let topic = format!("orders-{}", uuid::Uuid::new_v4().simple());
    let admin: AdminClient<DefaultClientContext> = ClientConfig::new()
        .set("bootstrap.servers", &brokers)
        .create()
        .unwrap();
    // A broker that just started may not take requests yet.
    let started = Instant::now();
    loop {
        let created = admin
            .create_topics(
                &[NewTopic::new(&topic, 4, TopicReplication::Fixed(1))],
                &AdminOptions::new(),
            )
            .await;
        match created.as_deref() {
            Ok([Ok(_)]) => break,
            other if started.elapsed() > Duration::from_secs(60) => panic!("{other:?}"),
            _ => tokio::time::sleep(Duration::from_secs(1)).await,
        }
    }

    let orch = orchestrator().await;
    let client = Client::new(&orch).unwrap();
    client
        .configure_queue(
            &topic,
            &QueueConfig {
                max_running: 200,
                max_per_key: 1,
                ..QueueConfig::default()
            },
        )
        .await
        .unwrap();
    let seen = Arc::new(Seen::default());
    let worker = tokio::spawn(
        Worker::new(
            client.clone(),
            WorkerConfig {
                concurrency: 100,
                poll_wait: Duration::from_millis(200),
                ..WorkerConfig::new(topic.clone())
            },
        )
        .run(Arc::new(Record(Arc::clone(&seen))), std::future::pending()),
    );

    let mut bridges = vec![
        bridge(&brokers, &topic, &orch),
        bridge(&brokers, &topic, &orch),
    ];
    let producer = {
        let (brokers, topic) = (brokers.clone(), topic.clone());
        tokio::spawn(async move {
            let producer: FutureProducer = ClientConfig::new()
                .set("bootstrap.servers", &brokers)
                .set("enable.idempotence", "true")
                .create()
                .unwrap();
            for n in 0..MESSAGES {
                let key = format!("k{}", n % 20);
                let value = json!({"order": n, "key": key}).to_string();
                producer
                    .send(
                        FutureRecord::to(&topic).key(&key).payload(&value),
                        Duration::from_secs(5),
                    )
                    .await
                    .unwrap();
                if n % 500 == 0 {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                }
            }
        })
    };

    // Kill a bridge three times while messages flow, replacing it each time.
    let mut kills = 0;
    let deadline = Instant::now() + Duration::from_secs(120);
    while (seen.runs.lock().unwrap().len() as i64) < MESSAGES {
        assert!(
            Instant::now() < deadline,
            "only {} of {MESSAGES} messages ran",
            seen.runs.lock().unwrap().len()
        );
        tokio::time::sleep(Duration::from_millis(1_000)).await;
        if kills < 3 && !producer.is_finished() {
            let mut killed = bridges.remove(0);
            let _ = killed.0.kill();
            let _ = killed.0.wait();
            kills += 1;
            bridges.push(bridge(&brokers, &topic, &orch));
        }
    }
    tokio::time::sleep(Duration::from_millis(500)).await;
    worker.abort();
    let runs = seen.runs.lock().unwrap();
    let twice: Vec<_> = runs.iter().filter(|(_, n)| **n > 1).collect();
    assert!(twice.is_empty(), "ran twice: {twice:?}");
    for (key, orders) in seen.per_key.lock().unwrap().iter() {
        assert!(
            orders.windows(2).all(|w| w[0] < w[1]),
            "key {key}: {orders:?}"
        );
    }
    eprintln!("{MESSAGES} messages, each ran once, in key order, across {kills} bridge kills");
    assert!(kills >= 1);
}
