//! Kafka topics as a [`Source`]: a bridge for moving consumers to the orchestrator gradually.
//!
//! Each message becomes a task with the idempotency key `kafka:<topic>:<partition>:<offset>`
//! and, by default, the message key as its concurrency key. Offsets are committed only once
//! the orchestrator holds the tasks, so after a crash or a rebalance messages are read again
//! and submitted again without creating anything twice. Messages of a partition are submitted
//! in offset order, so a queue with `max_per_key: 1` runs the messages of a key in order.

use std::collections::{BTreeMap, HashMap};
use std::time::Duration;

use rdkafka::consumer::{CommitMode, Consumer, StreamConsumer};
use rdkafka::{ClientConfig, Message, Offset, TopicPartitionList};
use serde_json::Value;
use wo_sdk::SubmitRequest;

use crate::{Error, Item, Outcome, Source};

/// How a message's value becomes a task.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Format {
    /// The value is the task's payload: JSON, or else a string.
    Payload,
    /// The value is a whole task as JSON, as `POST /v1/tasks` takes it.
    Task,
}

/// Settings of a [`KafkaSource`].
#[derive(Debug, Clone)]
pub struct KafkaConfig {
    pub brokers: String,
    pub group: String,
    pub topics: Vec<String>,
    /// The queue for tasks; `None` uses the topic's name.
    pub queue: Option<String>,
    pub format: Format,
    /// Use the message key as the task's concurrency key (default true).
    pub key_as_concurrency_key: bool,
    /// More settings for librdkafka, e.g. `security.protocol`.
    pub extra: Vec<(String, String)>,
}

impl KafkaConfig {
    pub fn new(brokers: impl Into<String>, group: impl Into<String>, topics: Vec<String>) -> Self {
        Self {
            brokers: brokers.into(),
            group: group.into(),
            topics,
            queue: None,
            format: Format::Payload,
            key_as_concurrency_key: true,
            extra: Vec::new(),
        }
    }
}

impl From<rdkafka::error::KafkaError> for Error {
    fn from(e: rdkafka::error::KafkaError) -> Self {
        Self::Source(format!("kafka: {e}"))
    }
}

/// Consumes Kafka topics as a consumer group member.
pub struct KafkaSource {
    consumer: StreamConsumer,
    config: KafkaConfig,
    /// Offsets handed out and not yet settled, by (topic, partition).
    pending: HashMap<(String, i32), Vec<i64>>,
}

/// After the first message, how long to wait for more to fill a batch.
const LINGER: Duration = Duration::from_millis(5);

impl KafkaSource {
    pub fn new(config: KafkaConfig) -> Result<Self, Error> {
        let mut client = ClientConfig::new();
        client
            .set("bootstrap.servers", &config.brokers)
            .set("group.id", &config.group)
            .set("enable.auto.commit", "false")
            .set("auto.offset.reset", "earliest")
            .set("enable.partition.eof", "false");
        for (k, v) in &config.extra {
            client.set(k, v);
        }
        let consumer: StreamConsumer = client.create()?;
        let topics: Vec<&str> = config.topics.iter().map(String::as_str).collect();
        consumer.subscribe(&topics)?;
        Ok(Self {
            consumer,
            config,
            pending: HashMap::new(),
        })
    }

    fn item(&self, msg: &rdkafka::message::BorrowedMessage<'_>) -> Item {
        let (topic, partition, offset) = (msg.topic(), msg.partition(), msg.offset());
        let id = format!("{topic}:{partition}:{offset}");
        let key = msg.key().map(|k| String::from_utf8_lossy(k).into_owned());
        let value = msg.payload().unwrap_or_default();
        let request = match self.config.format {
            Format::Payload => Ok(SubmitRequest {
                queue: self
                    .config
                    .queue
                    .clone()
                    .unwrap_or_else(|| topic.to_owned()),
                payload: serde_json::from_slice(value)
                    .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(value).into_owned())),
                ..SubmitRequest::default()
            }),
            Format::Task => serde_json::from_slice::<SubmitRequest>(value)
                .map_err(|e| format!("not a task: {e}")),
        }
        .map(|mut r| {
            r.idempotency_key
                .get_or_insert_with(|| format!("kafka:{id}"));
            if self.config.key_as_concurrency_key && r.concurrency_key.is_none() {
                r.concurrency_key = key;
            }
            r
        });
        Item { id, request }
    }
}

fn parse_id(id: &str) -> Option<(String, i32, i64)> {
    let (rest, offset) = id.rsplit_once(':')?;
    let (topic, partition) = rest.rsplit_once(':')?;
    Some((
        topic.to_owned(),
        partition.parse().ok()?,
        offset.parse().ok()?,
    ))
}

impl Source for KafkaSource {
    async fn next(&mut self, max: usize) -> Result<Vec<Item>, Error> {
        let mut items = Vec::new();
        let first = self.consumer.recv().await?;
        items.push(self.item(&first));
        drop(first);
        while items.len() < max {
            match tokio::time::timeout(LINGER, self.consumer.recv()).await {
                Ok(msg) => {
                    let msg = msg?;
                    items.push(self.item(&msg));
                }
                Err(_) => break,
            }
        }
        for item in &items {
            if let Some((topic, partition, offset)) = parse_id(&item.id) {
                self.pending
                    .entry((topic, partition))
                    .or_default()
                    .push(offset);
            }
        }
        Ok(items)
    }

    async fn done(&mut self, outcomes: Vec<(String, Outcome)>) -> Result<(), Error> {
        let mut settled: HashMap<(String, i32), Vec<i64>> = HashMap::new();
        for (id, outcome) in outcomes {
            if let Outcome::Rejected(why) = &outcome {
                tracing::warn!(%id, %why, "message refused by the orchestrator; skipped");
            }
            if let Some((topic, partition, offset)) = parse_id(&id) {
                settled.entry((topic, partition)).or_default().push(offset);
            }
        }
        let mut commit = TopicPartitionList::new();
        let mut rewind = BTreeMap::new();
        for ((topic, partition), offsets) in std::mem::take(&mut self.pending) {
            let done = settled
                .remove(&(topic.clone(), partition))
                .unwrap_or_default();
            let mut offsets = offsets;
            offsets.sort_unstable();
            // Commit up to the first offset not settled; read again from there.
            let first_open = offsets.iter().copied().find(|o| !done.contains(o));
            let next = first_open.unwrap_or_else(|| offsets.last().map_or(0, |o| o + 1));
            commit.add_partition_offset(&topic, partition, Offset::Offset(next))?;
            if first_open.is_some() {
                rewind.insert((topic, partition), next);
            }
        }
        if commit.count() > 0 {
            self.consumer.commit(&commit, CommitMode::Sync)?;
        }
        for ((topic, partition), offset) in rewind {
            self.consumer.seek(
                &topic,
                partition,
                Offset::Offset(offset),
                Duration::from_secs(5),
            )?;
        }
        Ok(())
    }
}
