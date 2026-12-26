//! One queue, one worker, one two-block workflow. Start an orchestrator, then:
//! `cargo run -p wo-sdk --example hello`

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};
use wo_sdk::{
    Client, Handler, HandlerError, Step, SubmitRequest, TaskContext, Worker, WorkerConfig,
};

struct Hello;

impl Handler for Hello {
    async fn handle(&self, ctx: TaskContext) -> Result<Value, HandlerError> {
        match ctx.block.as_deref() {
            Some("load") => Ok(json!({ "name": ctx.task_payload.get("name") })),
            Some("greet") => {
                let name = ctx
                    .results
                    .get("load")
                    .and_then(|r| r.get("name"))
                    .and_then(Value::as_str)
                    .unwrap_or("nobody");
                Ok(json!(format!("Hello, {name}!")))
            }
            other => Err(HandlerError::fatal(format!("unknown block {other:?}"))),
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let url = std::env::var("ORCH_URL").unwrap_or("http://localhost:8080".into());
    let client = Client::from_env(url)?; // sends API_TOKEN if it is set

    let worker = Worker::new(client.clone(), WorkerConfig::new("greetings"));
    tokio::spawn(worker.run(Arc::new(Hello), std::future::pending()));

    let request = SubmitRequest {
        queue: "greetings".into(),
        payload: json!({ "name": "Ada" }),
        // Tasks with the same key run one at a time, in arrival order.
        concurrency_key: Some("customer-42".into()),
        plan: Some(Step::sequence([Step::block("load"), Step::block("greet")])),
        ..SubmitRequest::default()
    };
    let task = client
        .submit_and_wait(&request, Duration::from_secs(10))
        .await?;
    println!("{:?}: {:?}", task.state, task.blocks);
    Ok(())
}
