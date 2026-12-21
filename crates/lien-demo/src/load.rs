//! Sends lien operations through the LMS's API and checks every account afterwards.
//!
//! The operations of one account are sent one after another without waiting for the earlier
//! ones to finish, and many depend on them (modify or delete a lien whose creation is
//! still queued). Any change of order gives a wrong total or an unexpected rejection.

use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use futures::{StreamExt, TryStreamExt, stream};
use mongodb::Collection;
use mongodb::bson::{Bson, Document, doc};
use rand::RngExt;
use serde_json::{Value, json};
use tracing::Instrument;

use crate::cbs::{OpenAccounts, Stats};
use crate::{AnyError, LienDb, env, now_ms};

const BALANCE: i64 = 1_000_000_000;

/// What an account must look like in the end.
#[derive(Default)]
struct Expected {
    /// Type and amount by lien id.
    liens: BTreeMap<String, (i32, i64)>,
    applied: i64,
    rejected: i64,
    /// Operations that had to be sent again.
    resent: u64,
}

struct Api {
    http: reqwest::Client,
    lms: String,
    cbs: String,
}

enum Call {
    Create(i32, i64),
    Modify(String, i64),
    Delete(String),
}

impl Api {
    fn new() -> Result<Self, AnyError> {
        Ok(Self {
            http: reqwest::Client::builder()
                .timeout(Duration::from_secs(40))
                .build()?,
            lms: env("LMS_URL", "http://localhost:8090".to_owned()),
            cbs: env("CBS_URL", "http://localhost:9100".to_owned()),
        })
    }

    async fn cbs_stats(&self) -> Result<Stats, AnyError> {
        let url = format!("{}/stats", self.cbs);
        Ok(self.http.get(url).send().await?.json().await?)
    }

    async fn open(&self, ids: &[String]) -> Result<(), AnyError> {
        for chunk in ids.chunks(5_000) {
            let body = OpenAccounts {
                ids: chunk.to_vec(),
                balance: BALANCE,
            };
            let url = format!("{}/accounts", self.cbs);
            let resp = self.http.post(url).json(&body).send().await?;
            resp.error_for_status()?;
        }
        Ok(())
    }

    /// Sends one operation until it is accepted. Returns the answer and the extra tries.
    async fn send(
        &self,
        account: &str,
        key: &str,
        call: &Call,
        wait: bool,
    ) -> Result<(Value, u64), AnyError> {
        let base = format!("{}/accounts/{account}/liens", self.lms);
        let mut tries = 0;
        loop {
            let req = match call {
                Call::Create(t, a) => {
                    let url = format!("{base}?wait={wait}");
                    self.http.post(url).json(&json!({"type": t, "amount": a}))
                }
                Call::Modify(id, a) => {
                    let url = format!("{base}/{id}?wait={wait}");
                    self.http.put(url).json(&json!({ "amount": a }))
                }
                Call::Delete(id) => self.http.delete(format!("{base}/{id}?wait={wait}")),
            };
            let mut req = req.header("idempotency-key", key);
            for (name, value) in wo_telemetry::current_trace_headers() {
                req = req.header(name, value);
            }
            let problem = match req.send().await {
                Ok(r) if r.status().is_success() || r.status().as_u16() == 422 => {
                    return Ok((r.json().await?, tries));
                }
                Ok(r) if r.status().is_client_error() => {
                    return Err(format!("LMS refused {key}: {}", r.text().await?).into());
                }
                Ok(r) => r.status().to_string(),
                Err(err) => err.to_string(),
            };
            tries += 1;
            if tries > 300 {
                return Err(format!("{key} was never accepted: {problem}").into());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

fn pick(liens: &BTreeMap<String, (i32, i64)>) -> Option<String> {
    let n = liens.len();
    (n > 0)
        .then(|| liens.keys().nth(rand::rng().random_range(0..n)).cloned())
        .flatten()
}

/// Sends an account's operations in order and keeps track of what must come out.
async fn drive(api: &Api, account: String, ops: usize) -> Result<(String, Expected), AnyError> {
    let mut want = Expected::default();
    let mut deleted: Option<String> = None;
    for i in 0..ops {
        let (dice, lien_type, amount) = {
            let mut rng = rand::rng();
            (
                rng.random_range(0..100),
                rng.random_range(1..=10),
                rng.random_range(100..10_000),
            )
        };
        // 30% modify, 15% delete, 3% more than the balance, 3% on a deleted lien.
        let call = match (dice, pick(&want.liens), &deleted) {
            (0..30, Some(id), _) => Call::Modify(id, amount),
            (30..45, Some(id), _) => Call::Delete(id),
            (45..48, _, _) => Call::Create(lien_type, BALANCE + 1),
            (48..51, _, Some(id)) => Call::Modify(id.clone(), amount),
            _ => Call::Create(lien_type, amount),
        };
        let span = tracing::info_span!("lien operation", account = %account);
        let (answer, resent) = api
            .send(&account, &format!("{account}-{i}"), &call, false)
            .instrument(span)
            .await?;
        want.resent += resent;
        want.applied += 1;
        match call {
            Call::Create(_, a) if a > BALANCE => {
                want.applied -= 1;
                want.rejected += 1;
            }
            Call::Create(t, a) => {
                let id = answer["lien_id"].as_str().ok_or("no lien_id")?;
                want.liens.insert(id.to_owned(), (t, a));
            }
            Call::Modify(id, a) => match want.liens.get_mut(&id) {
                Some(lien) => lien.1 = a,
                None => {
                    want.applied -= 1;
                    want.rejected += 1;
                }
            },
            Call::Delete(id) => {
                want.liens.remove(&id);
                deleted = Some(id);
            }
        }
    }
    Ok((account, want))
}

/// Documents by `_id` or `account`, for the accounts of one run.
async fn by_account(
    from: &Collection<Document>,
    field: &str,
    run: &str,
) -> Result<BTreeMap<String, Vec<Document>>, AnyError> {
    // "/" is the character after ".", which ends the run's name.
    let range = doc! { field: { "$gte": format!("{run}."), "$lt": format!("{run}/") } };
    let mut docs = from.find(range).await?;
    let mut out = BTreeMap::<String, Vec<Document>>::new();
    while let Some(d) = docs.try_next().await? {
        out.entry(d.get_str(field)?.to_owned()).or_default().push(d);
    }
    Ok(out)
}

/// Differences between what an account must be and what the databases hold.
fn problems(want: &Expected, liens: &[Document], agg: &Document, cbs: &Document) -> Vec<String> {
    let mut found = Vec::new();
    let mut check = |name: &str, got: i64, want: i64| {
        if got != want {
            found.push(format!("{name} is {got}, not {want}"));
        }
    };
    let total = want.liens.values().map(|(_, a)| a).sum();
    let n = |d: &Document, field| d.get_i64(field).unwrap_or(-1);
    check("aggregated amount", n(agg, "amount"), total);
    check("CBS total", n(cbs, "lien_total"), total);
    check("lien count", n(agg, "liens"), want.liens.len() as i64);
    check("applied", n(agg, "applied"), want.applied);
    check("rejected", n(agg, "rejected"), want.rejected);
    let have: BTreeMap<String, (i32, i64)> = liens
        .iter()
        .filter_map(|l| {
            let id = l.get_str("_id").ok()?.to_owned();
            Some((id, (l.get_i32("type").ok()?, l.get_i64("amount").ok()?)))
        })
        .collect();
    if have != want.liens {
        found.push("the liens differ".into());
    }
    if agg.get("lock") != Some(&Bson::Null) {
        found.push("still locked".into());
    }
    found
}

pub async fn run(ops: usize, accounts: usize) -> Result<(), AnyError> {
    let accounts = accounts.clamp(1, ops.max(1));
    let (api, db) = (Api::new()?, LienDb::connect().await?);
    let run = format!("run-{}", now_ms());
    let ids: Vec<String> = (0..accounts).map(|i| format!("{run}.{i}")).collect();
    api.open(&ids).await?;
    let before = api.cbs_stats().await?;
    println!("{run}: {ops} operations on {accounts} accounts");

    let started = Instant::now();
    let mine = ids.into_iter().enumerate().map(|(i, id)| {
        let share = ops / accounts + usize::from(i < ops % accounts);
        drive(&api, id, share)
    });
    let submitters = env("SUBMITTERS", 200);
    let sending = async {
        let sent: Vec<_> = stream::iter(mine)
            .buffer_unordered(submitters)
            .try_collect()
            .await?;
        Ok::<_, AnyError>((sent, started.elapsed()))
    };
    let watching = watch(&db, &run, ops as i64, started);
    let ((expected, sent_in), took) = tokio::try_join!(sending, watching)?;
    let after = api.cbs_stats().await?;

    let liens = by_account(&db.liens, "account", &run).await?;
    let aggregated = by_account(&db.aggregated, "_id", &run).await?;
    let cbs = by_account(&crate::cbs_accounts().await?, "_id", &run).await?;
    let none = Document::new();
    let first = |m: &BTreeMap<String, Vec<Document>>, id: &str| {
        m.get(id).and_then(|v| v.first()).unwrap_or(&none).clone()
    };
    let mut wrong = 0;
    let (mut applied, mut rejected, mut resent) = (0, 0, 0);
    for (id, want) in &expected {
        applied += want.applied;
        rejected += want.rejected;
        resent += want.resent;
        let mine = liens.get(id).map(Vec::as_slice).unwrap_or_default();
        let found = problems(want, mine, &first(&aggregated, id), &first(&cbs, id));
        if !found.is_empty() {
            wrong += 1;
            if wrong <= 5 {
                println!("  WRONG {id}: {}", found.join("; "));
            }
        }
    }
    let secs = took.as_secs_f64();
    println!("\nRESULT {ops} operations on {accounts} accounts");
    println!(
        "  accepted in {:.1}s, all done in {secs:.1}s ({:.0} operations/s)",
        sent_in.as_secs_f64(),
        ops as f64 / secs
    );
    println!(
        "  accounts: {} correct, {wrong} wrong (liens, aggregate and CBS compared)",
        expected.len() - wrong
    );
    println!("  operations: {applied} applied, {rejected} rejected as intended, {resent} resent");
    if after.started_at == before.started_at {
        let busy = (after.busy_ms - before.busy_ms) as f64 / 1_000.0;
        println!(
            "  CBS: {:.0} calls at once on average, {} failures, {} repeats, {} overlaps on one account",
            busy / secs,
            after.errors - before.errors,
            after.repeated - before.repeated,
            after.overlaps - before.overlaps
        );
        if accounts == 1 {
            println!(
                "  one account: {:.0} ms per operation, of which {:.0} ms in the CBS",
                secs * 1_000.0 / ops as f64,
                busy * 1_000.0 / ops as f64
            );
        }
    } else {
        println!("  CBS: restarted during the run, so its counters say nothing");
    }
    if wrong > 0 {
        return Err(format!("{wrong} accounts are wrong").into());
    }
    Ok(())
}

/// Waits until every operation of the run is applied or rejected.
async fn watch(db: &LienDb, run: &str, ops: i64, started: Instant) -> Result<Duration, AnyError> {
    let mut last = (0, Instant::now());
    let mut report = Instant::now();
    loop {
        let range = doc! { "_id": { "$gte": format!("{run}."), "$lt": format!("{run}/") } };
        let sum = doc! { "$group": {
            "_id": Bson::Null, "done": { "$sum": { "$add": ["$applied", "$rejected"] } },
        } };
        let mut rows = db
            .aggregated
            .aggregate([doc! { "$match": range }, sum])
            .await?;
        let done = match rows.try_next().await? {
            Some(row) => row.get_i64("done")?,
            None => 0,
        };
        if done >= ops {
            return Ok(started.elapsed());
        }
        if done > last.0 {
            last = (done, Instant::now());
        }
        if last.1.elapsed() > Duration::from_secs(90) {
            return Err(format!("no progress for 90 s at {done} of {ops}").into());
        }
        if report.elapsed() > Duration::from_secs(5) {
            report = Instant::now();
            println!("{:>5.0}s | {done:>8} done", started.elapsed().as_secs_f64());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Runs operations one at a time on an idle system: the least one can take.
pub async fn latency(ops: usize) -> Result<(), AnyError> {
    let api = Api::new()?;
    let account = format!("latency-{}", now_ms());
    api.open(std::slice::from_ref(&account)).await?;
    let (mut total, mut own) = (Vec::new(), Vec::new());
    for i in 0..ops {
        let started = Instant::now();
        let call = Call::Create(1, 100);
        let (answer, _) = api
            .send(&account, &format!("{account}-{i}"), &call, true)
            .await?;
        let ms = started.elapsed().as_secs_f64() * 1_000.0;
        let cbs = answer["result"]["cbs_ms"].as_f64();
        total.push(ms);
        own.push(ms - cbs.ok_or_else(|| format!("operation failed: {answer}"))?);
    }
    println!("RESULT {ops} operations, one at a time");
    for (name, ms) in [
        ("request to final answer", &mut total),
        ("without the CBS's own time", &mut own),
    ] {
        ms.sort_by(f64::total_cmp);
        let p = |q: f64| {
            let i = (ms.len() as f64 * q) as usize;
            ms.get(i.min(ms.len().saturating_sub(1))).copied()
        };
        println!(
            "  {name:<27} p50 {:>6.1} ms  p99 {:>6.1} ms",
            p(0.5).unwrap_or(0.0),
            p(0.99).unwrap_or(0.0)
        );
    }
    Ok(())
}
