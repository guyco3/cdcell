// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! [`Broker`] over a NATS JetStream durable pull consumer, fed by the
//! bucket's S3 event notifications (MinIO's `notify_nats` target, JetStream
//! enabled). Messages drained in a run are held until [`Broker::ack`]
//! (after the keys files are durable) or naked by [`Broker::abandon`].

use std::time::Duration;

use anyhow::{Context, Result};
use async_nats::jetstream::{self, consumer::pull, AckKind};
use async_trait::async_trait;
use futures::StreamExt;
use tokio::sync::Mutex;
use tracing::{debug, warn};

use super::{parse_s3_records, Broker, Note};

/// Where to consume from.
#[derive(Clone, Debug)]
pub struct JetStreamConfig {
    pub url: String,
    pub stream: String,
    /// Durable consumer name (created if missing).
    pub consumer: String,
    /// Optional subject filter (e.g. `celld.objects`).
    pub subject: Option<String>,
    /// The source bucket's key prefix, stripped from every key.
    pub prefix: String,
    /// How long an unacknowledged message stays in flight before
    /// JetStream redelivers it: longer than the drain-to-ack window.
    pub ack_wait: Duration,
}

pub struct JetStream {
    consumer: jetstream::consumer::Consumer<pull::Config>,
    prefix: String,
    held: Mutex<Vec<jetstream::Message>>,
}

/// Largest fetch per pull request.
const FETCH: usize = 500;

impl JetStream {
    pub async fn connect(cfg: &JetStreamConfig) -> Result<JetStream> {
        let nats = async_nats::connect(&cfg.url)
            .await
            .with_context(|| format!("connect to NATS at {}", cfg.url))?;
        let js = jetstream::new(nats);
        let stream = js
            .get_stream(&cfg.stream)
            .await
            .with_context(|| format!("JetStream stream {}", cfg.stream))?;
        let consumer = stream
            .get_or_create_consumer(
                &cfg.consumer,
                pull::Config {
                    durable_name: Some(cfg.consumer.clone()),
                    ack_policy: jetstream::consumer::AckPolicy::Explicit,
                    max_ack_pending: 100_000,
                    ack_wait: cfg.ack_wait,
                    filter_subject: cfg.subject.clone().unwrap_or_default(),
                    ..Default::default()
                },
            )
            .await
            .with_context(|| format!("JetStream consumer {}", cfg.consumer))?;
        Ok(JetStream {
            consumer,
            prefix: cfg.prefix.clone(),
            held: Mutex::new(Vec::new()),
        })
    }
}

#[async_trait]
impl Broker for JetStream {
    async fn drain(&self, max: usize) -> Result<Vec<Note>> {
        let mut held = self.held.lock().await;
        let mut notes = Vec::new();
        let mut msgs = 0usize;
        while msgs < max {
            let want = FETCH.min(max - msgs);
            let mut batch = self
                .consumer
                .fetch()
                .max_messages(want)
                .expires(Duration::from_secs(1))
                .messages()
                .await
                .context("JetStream fetch")?;
            let mut got = 0;
            while let Some(m) = batch.next().await {
                let m = match m {
                    Ok(m) => m,
                    Err(e) => {
                        warn!(%e, "JetStream fetch error");
                        break;
                    }
                };
                got += 1;
                notes.extend(parse_s3_records(&m.payload, &self.prefix));
                held.push(m);
            }
            msgs += got;
            if got < want {
                break;
            }
        }
        debug!(messages = msgs, notes = notes.len(), "drained");
        Ok(notes)
    }

    async fn ack(&self) -> Result<()> {
        let msgs = std::mem::take(&mut *self.held.lock().await);
        // A lost ack is a redelivery: the next run sees the key again and
        // drops it at or below the cursor.
        let failed = futures::stream::iter(msgs)
            .map(|m| async move { m.double_ack().await.is_err() })
            .buffer_unordered(64)
            .filter(|f| futures::future::ready(*f))
            .count()
            .await;
        if failed > 0 {
            warn!(
                failed,
                "JetStream acks failed; those messages will be redelivered"
            );
        }
        Ok(())
    }

    async fn abandon(&self) {
        let msgs = std::mem::take(&mut *self.held.lock().await);
        for m in msgs {
            if let Err(e) = m.ack_with(AckKind::Nak(None)).await {
                warn!(%e, "JetStream nak failed");
            }
        }
    }
}
