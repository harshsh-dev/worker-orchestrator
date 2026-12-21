//! Creates orders in MongoDB, submits one workflow per order as fast as it can, waits for
//! them all and checks every order.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use futures::{StreamExt, TryStreamExt, stream};
use mongodb::IndexModel;
use mongodb::bson::{Document, doc};
use serde_json::json;
use tracing::Instrument;
use wo_sdk::{BlockSpec, Client, QueueConfig, Step, SubmitRequest};

use crate::{API_QUEUE, AnyError, READ_QUEUE, WRITE_QUEUE, env, now_ms, price_of};

fn block(name: &str, queue: &str) -> Step {
    Step::Block(BlockSpec {
        name: name.into(),
        queue: Some(queue.into()),
        ..BlockSpec::default()
    })
}

async fn submit(client: Client, id: String) -> Result<(), wo_sdk::ClientError> {
    let request = SubmitRequest {
        queue: READ_QUEUE.into(),
        payload: json!({ "order_id": id, "submitted_at": now_ms() }),
        idempotency_key: Some(id),
        plan: Some(Step::sequence([
            block("load-order", READ_QUEUE),
            block("price-order", API_QUEUE),
            block("save-order", WRITE_QUEUE),
        ])),
        ..SubmitRequest::default()
    };
    let mut tries = 0;
    loop {
        match client.submit(&request).await {
            Ok(_) => return Ok(()),
            Err(err) if tries >= 60 => return Err(err),
            Err(err) => {
                tries += 1;
                tracing::warn!(%err, "submit failed; trying again");
                tokio::time::sleep(Duration::from_millis(500)).await;
            }
        }
    }
}

pub async fn run(count: usize) -> Result<(), AnyError> {
    let orders = crate::orders().await?;
    let client = crate::orchestrator()?;
    for (queue, limit) in [
        (READ_QUEUE, env("READ_LIMIT", 50)),
        (API_QUEUE, env("API_LIMIT", 100)),
        (WRITE_QUEUE, env("WRITE_LIMIT", 50)),
    ] {
        let config = QueueConfig {
            max_running: limit,
            lease_ms: 10_000,
            max_attempts: 6,
            ..QueueConfig::default()
        };
        let mut tries = 0;
        while let Err(err) = client.configure_queue(queue, &config).await {
            tries += 1;
            if tries > 60 {
                return Err(err.into());
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }

    let run = format!("run-{}", now_ms());
    orders
        .create_index(
            IndexModel::builder()
                .keys(doc! { "run": 1, "status": 1 })
                .build(),
        )
        .await?;
    let ids: Vec<String> = (0..count).map(|i| format!("{run}-{i}")).collect();
    for (n, chunk) in ids.chunks(5_000).enumerate() {
        let docs = chunk.iter().enumerate().map(|(i, id)| {
            let amount = 1_000 + ((n * 5_000 + i) % 9_000) as i64;
            doc! { "_id": id, "run": &run, "status": "new", "amount": amount, "updates": 0_i64 }
        });
        orders.insert_many(docs).await?;
    }
    println!("{run}: created {count} orders in MongoDB");

    let started = Instant::now();
    let submitting = {
        let client = client.clone();
        let parallel = env("SUBMITTERS", 200);
        tokio::spawn(async move {
            stream::iter(ids)
                .map(|id| {
                    let span = tracing::info_span!("order workflow", order = %id);
                    submit(client.clone(), id).instrument(span)
                })
                .buffer_unordered(parallel)
                .try_collect::<Vec<_>>()
                .await
                .map(|_| started.elapsed())
        })
    };

    println!("  time |     done | waiting (running) read / api / write");
    let every = Duration::from_secs(env("REPORT_SECS", 5));
    let (mut done, mut last_progress) = (0, Instant::now());
    let total = count as u64;
    let mut next_report = Instant::now();
    while done < total {
        tokio::time::sleep(Duration::from_millis(250)).await;
        let now_done = orders
            .count_documents(doc! { "run": &run, "status": "done" })
            .await?;
        if now_done > done {
            last_progress = Instant::now();
        }
        done = now_done;
        if last_progress.elapsed() > Duration::from_secs(90) {
            println!("no progress for 90 s; giving up");
            break;
        }
        if Instant::now() >= next_report {
            next_report += every;
            let stats = client.queues().await.unwrap_or_default();
            let show = |name: &str| {
                stats.iter().find(|q| q.name == name).map_or_else(
                    || "-".to_owned(),
                    |q| format!("{} ({})", q.ready + q.retry_wait, q.running),
                )
            };
            println!(
                "{:>5.0}s | {done:>8} | {} / {} / {}",
                started.elapsed().as_secs_f64(),
                show(READ_QUEUE),
                show(API_QUEUE),
                show(WRITE_QUEUE)
            );
        }
    }
    let took = started.elapsed();
    let submit_time = submitting.await??;

    let all: Vec<Document> = orders
        .find(doc! { "run": &run })
        .await?
        .try_collect()
        .await?;
    let mut wrong = 0;
    let mut workers = BTreeMap::<String, u64>::new();
    let mut stages: [Vec<i64>; 4] = Default::default();
    for o in &all {
        let ok = o.get_str("status") == Ok("done")
            && o.get_i64("updates") == Ok(1)
            && o.get_i64("price").ok() == o.get_i64("amount").ok().map(price_of);
        if !ok {
            wrong += 1;
            continue;
        }
        *workers
            .entry(o.get_str("saved_by").unwrap_or("?").to_owned())
            .or_default() += 1;
        let at = |field| o.get_i64(field).unwrap_or_default();
        let times = [
            at("read_at") - at("submitted_at"),
            at("api_at") - at("read_at"),
            at("write_at") - at("api_at"),
            at("done_at") - at("submitted_at"),
        ];
        for (stage, ms) in stages.iter_mut().zip(times) {
            stage.push(ms);
        }
    }
    println!("\nRESULT {count} workflows");
    println!(
        "  all submitted in {:.1}s ({:.0}/s), all done in {:.1}s ({:.0} workflows/s)",
        submit_time.as_secs_f64(),
        count as f64 / submit_time.as_secs_f64(),
        took.as_secs_f64(),
        done as f64 / took.as_secs_f64()
    );
    println!(
        "  orders: {} correct and updated exactly once, {wrong} wrong",
        all.len() - wrong
    );
    for (name, ms) in [
        "submit to read start",
        "read start to API start",
        "API start to write start",
        "end to end",
    ]
    .iter()
    .zip(&mut stages)
    {
        ms.sort_unstable();
        let p = |q: f64| {
            ms.get(((ms.len() as f64 * q) as usize).min(ms.len().saturating_sub(1)))
                .map_or(0.0, |v| *v as f64 / 1_000.0)
        };
        println!("  {name:<25} p50 {:>7.2}s  p99 {:>7.2}s", p(0.5), p(0.99));
    }
    println!("  saved by worker: {workers:?}");
    if wrong > 0 || all.len() != count {
        return Err(format!("{wrong} orders are wrong").into());
    }
    Ok(())
}
