//! Smoke test for a running connector, through its queues.
//!
//! ```sh
//! INPUT_QUEUE=… OUTPUT_QUEUE=… SMOKE_TO=+41… smoke
//! ```
//!
//! Sends a text, a poll and a vote on that poll to `SMOKE_TO` (a test contact),
//! and checks that each command is acknowledged and that the text and the poll
//! reach the contact's phone (a delivery receipt). The vote is checked by its
//! acknowledgement only; WhatsApp acknowledges a malformed vote too, so look at
//! the phone to confirm it. Prints one line per check and
//! exits non-zero if any fails.
//!
//! It **consumes** `OUTPUT_QUEUE`: every event it reads is deleted, because a
//! FIFO queue does not move past a message group's oldest undeleted message.
//! Run it only against a queue no application consumes, such as a test broker.
//!
//! `SMOKE_TIMEOUT` (seconds, default 60) bounds each wait. AWS_REGION defaults to
//! us-east-1; AWS_ENDPOINT_URL and the SDK's credential variables apply.
use aws_sdk_sqs::Client;
use serde_json::{Value, json};
use std::time::{Duration, Instant};

struct Smoke {
    sqs: Client,
    input: String,
    output: String,
    fifo: bool,
    to: String,
    timeout: Duration,
    /// Output events read so far but not yet matched.
    seen: Vec<Value>,
}

impl Smoke {
    async fn command(&self, mut body: Value) -> Result<String, String> {
        let correlation = format!("smoke-{}", uuid::Uuid::new_v4());
        body["correlation_id"] = correlation.clone().into();
        body["to"] = self.to.clone().into();
        let mut request = self
            .sqs
            .send_message()
            .queue_url(&self.input)
            .message_body(body.to_string());
        if self.fifo {
            request = request
                .message_group_id(&self.to)
                .message_deduplication_id(uuid::Uuid::new_v4().to_string());
        }
        request
            .send()
            .await
            .map_err(|e| aws_sdk_sqs::error::DisplayErrorContext(&e).to_string())?;
        Ok(correlation)
    }

    /// Read (and delete) output events until `matches` accepts one.
    async fn wait(
        &mut self,
        what: &str,
        matches: impl Fn(&Value) -> bool,
    ) -> Result<Value, String> {
        if let Some(index) = self.seen.iter().position(&matches) {
            return Ok(self.seen.remove(index));
        }
        let deadline = Instant::now() + self.timeout;
        while Instant::now() < deadline {
            let received = self
                .sqs
                .receive_message()
                .queue_url(&self.output)
                .max_number_of_messages(10)
                .wait_time_seconds(5)
                .send()
                .await
                .map_err(|e| aws_sdk_sqs::error::DisplayErrorContext(&e).to_string())?;
            for message in received.messages.unwrap_or_default() {
                if let Some(handle) = message.receipt_handle() {
                    self.sqs
                        .delete_message()
                        .queue_url(&self.output)
                        .receipt_handle(handle)
                        .send()
                        .await
                        .map_err(|e| aws_sdk_sqs::error::DisplayErrorContext(&e).to_string())?;
                }
                let Some(event) = message.body().and_then(|b| serde_json::from_str(b).ok()) else {
                    continue;
                };
                if matches(&event) {
                    return Ok(event);
                }
                self.seen.push(event);
            }
        }
        Err(format!("timed out waiting for {what}"))
    }

    async fn ack(&mut self, correlation: &str) -> Result<Value, String> {
        let ack = self
            .wait("the command_ack", |e| {
                e["type"] == "command_ack" && e["payload"]["correlation_id"] == correlation
            })
            .await?;
        if ack["payload"]["ok"] == true {
            Ok(ack["payload"].clone())
        } else {
            Err(format!("not ok: {}", ack["payload"]["error"]))
        }
    }

    /// A `messages.update` reporting delivery (status 3 or more) for `id`.
    async fn delivered(&mut self, id: &str) -> Result<(), String> {
        self.wait("a delivery receipt", |e| {
            e["event"] == "messages.update"
                && e["payload"].as_array().is_some_and(|updates| {
                    updates.iter().any(|u| {
                        u["key"]["id"] == id
                            && u["update"]["status"].as_u64().is_some_and(|s| s >= 3)
                    })
                })
        })
        .await
        .map(|_| ())
    }
}

fn report(name: &str, result: &Result<impl std::fmt::Display, String>) -> bool {
    match result {
        Ok(detail) => println!("PASS  {name} {detail}"),
        Err(error) => println!("FAIL  {name}: {error}"),
    }
    result.is_ok()
}

#[tokio::main]
async fn main() {
    let var = |name: &str| std::env::var(name).ok().filter(|v| !v.is_empty());
    let (Some(input), Some(output), Some(to)) =
        (var("INPUT_QUEUE"), var("OUTPUT_QUEUE"), var("SMOKE_TO"))
    else {
        eprintln!("INPUT_QUEUE, OUTPUT_QUEUE and SMOKE_TO are required (see the source header)");
        std::process::exit(2);
    };
    let timeout = var("SMOKE_TIMEOUT")
        .and_then(|s| s.parse().ok())
        .map_or(Duration::from_secs(60), Duration::from_secs);
    let mut loader = aws_config::defaults(aws_config::BehaviorVersion::latest()).region(
        aws_config::Region::new(var("AWS_REGION").unwrap_or_else(|| "us-east-1".into())),
    );
    if let Some(endpoint) = var("AWS_ENDPOINT_URL") {
        loader = loader.endpoint_url(endpoint);
    }
    let to: String = to
        .chars()
        .filter(|c| *c != '+' && !c.is_whitespace())
        .collect();
    let mut smoke = Smoke {
        sqs: Client::new(&loader.load().await),
        fifo: baileys_sqs::output::is_fifo_queue(&input),
        input,
        output,
        to,
        timeout,
        seen: Vec::new(),
    };
    let mut passed = true;

    let text = format!("smoke test {}", chrono_free_timestamp());
    let sent = async {
        let id = smoke
            .command(json!({"type":"send_text","text":text}))
            .await?;
        smoke.ack(&id).await
    }
    .await;
    let text_id = sent
        .as_ref()
        .ok()
        .and_then(|a| a["message_id"].as_str().map(str::to_owned));
    passed &= report(
        "send_text acknowledged",
        &sent.map(|a| a["message_id"].to_string()),
    );
    if let Some(id) = &text_id {
        passed &= report("text delivered", &smoke.delivered(id).await.map(|()| ""));
    }

    let poll = async {
        let id = smoke
            .command(json!({"type":"send_poll","poll":{"name":"Smoke test","values":["A","B"],"selectableCount":1}}))
            .await?;
        smoke.ack(&id).await
    }
    .await;
    let poll_key = poll.as_ref().ok().and_then(|a| {
        Some((
            a["message_id"].as_str()?.to_owned(),
            a["to"].as_str()?.to_owned(),
        ))
    });
    passed &= report(
        "send_poll acknowledged",
        &poll.map(|a| a["message_id"].to_string()),
    );
    if let Some((id, chat)) = poll_key {
        passed &= report("poll delivered", &smoke.delivered(&id).await.map(|()| ""));
        let vote = async {
            let correlation = smoke
                .command(json!({
                    "type":"vote_poll",
                    "message_key":{"id":id,"remoteJid":chat,"fromMe":true},
                    "selected_options":["A"]
                }))
                .await?;
            smoke.ack(&correlation).await
        }
        .await;
        passed &= report(
            "vote_poll acknowledged",
            &vote.map(|a| a["voter_jid"].to_string()),
        );
    }

    println!(
        "{}",
        if passed {
            "smoke test passed"
        } else {
            "smoke test FAILED"
        }
    );
    std::process::exit(if passed { 0 } else { 1 });
}

/// Seconds since the Unix epoch, to tell runs apart in the chat.
fn chrono_free_timestamp() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs())
}
