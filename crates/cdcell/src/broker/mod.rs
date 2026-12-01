// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! The broker seam (design §2.1, §3.2): where a run finds the celld
//! objects written since the last run.
//!
//! A run drains up to N notifications, writes them to keys files in the
//! state prefix, and only then acknowledges them ([`Broker::ack`]). A run
//! that fails before that gives them back ([`Broker::abandon`]), and the
//! broker redelivers them (at least once). Ordering is never assumed.
//!
//! - [`jetstream::JetStream`]: a NATS JetStream durable pull consumer
//!   (the quickstart and e2e stacks: MinIO publishes S3 events into it);
//! - [`MemBroker`]: in memory, at least once, for tests.

pub mod jetstream;

use std::collections::VecDeque;
use std::sync::Mutex;

use anyhow::Result;
use async_trait::async_trait;

use crate::keys;

/// One notified object: its key (URL-decoded, the source prefix
/// stripped) and its size in bytes (0 if the event did not say).
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Note {
    pub key: String,
    pub size: u64,
}

impl Note {
    pub fn new(key: impl Into<String>, size: u64) -> Note {
        Note {
            key: key.into(),
            size,
        }
    }
}

#[async_trait]
pub trait Broker: Send + Sync {
    /// Up to `max` notifications (in no particular order) not yet
    /// acknowledged. They stay in flight until [`Broker::ack`] or
    /// [`Broker::abandon`].
    async fn drain(&self, max: usize) -> Result<Vec<Note>>;
    /// Acknowledges everything drained so far: call only once the keys
    /// are durable in the state prefix.
    async fn ack(&self) -> Result<()>;
    /// Gives back everything drained and not acknowledged (redelivered).
    async fn abandon(&self);
}

/// The notifications of one S3 / MinIO event message (`{"Records": [...]}`):
/// `ObjectCreated` records only, keys URL-decoded (S3 encodes them, `+`
/// for space), under `prefix` (stripped). Test events (`s3:TestEvent`,
/// no `Records`) and anything unparseable yield nothing.
pub fn parse_s3_records(payload: &[u8], prefix: &str) -> Vec<Note> {
    let Ok(v) = serde_json::from_slice::<serde_json::Value>(payload) else {
        return Vec::new();
    };
    let Some(rs) = v["Records"].as_array() else {
        return Vec::new();
    };
    rs.iter()
        .filter(|r| {
            r["eventName"]
                .as_str()
                .is_some_and(|n| n.contains("ObjectCreated"))
        })
        .filter_map(|r| {
            let o = &r["s3"]["object"];
            let key = keys::url_decode(o["key"].as_str()?);
            let key = key.strip_prefix(prefix)?.to_string();
            Some(Note {
                key,
                size: o["size"].as_u64().unwrap_or(0),
            })
        })
        .collect()
}

#[derive(Default)]
struct MemSt {
    queue: VecDeque<Note>,
    inflight: Vec<Note>,
    acked: u64,
    drains: u64,
}

/// An in-memory broker: at least once (abandoned notifications come back
/// first), duplicates allowed.
#[derive(Default)]
pub struct MemBroker {
    st: Mutex<MemSt>,
}

impl MemBroker {
    pub fn new() -> MemBroker {
        MemBroker::default()
    }

    pub fn publish(&self, note: Note) {
        self.st.lock().unwrap().queue.push_back(note);
    }

    pub fn publish_all(&self, notes: impl IntoIterator<Item = Note>) {
        self.st.lock().unwrap().queue.extend(notes);
    }

    /// Notifications not acknowledged (queued or in flight).
    pub fn unacked(&self) -> usize {
        let st = self.st.lock().unwrap();
        st.queue.len() + st.inflight.len()
    }

    pub fn inflight(&self) -> usize {
        self.st.lock().unwrap().inflight.len()
    }

    /// Notifications acknowledged so far.
    pub fn acked(&self) -> u64 {
        self.st.lock().unwrap().acked
    }

    pub fn drains(&self) -> u64 {
        self.st.lock().unwrap().drains
    }
}

#[async_trait]
impl Broker for MemBroker {
    async fn drain(&self, max: usize) -> Result<Vec<Note>> {
        let mut st = self.st.lock().unwrap();
        st.drains += 1;
        let n = max.min(st.queue.len());
        let got: Vec<Note> = st.queue.drain(..n).collect();
        st.inflight.extend(got.iter().cloned());
        Ok(got)
    }

    async fn ack(&self) -> Result<()> {
        let mut st = self.st.lock().unwrap();
        st.acked += st.inflight.len() as u64;
        st.inflight.clear();
        Ok(())
    }

    async fn abandon(&self) {
        let mut st = self.st.lock().unwrap();
        let back = std::mem::take(&mut st.inflight);
        for n in back.into_iter().rev() {
            st.queue.push_front(n);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_s3_records_url_decodes_and_filters_created() {
        let p = serde_json::json!({"Records": [
            {"eventName": "s3:ObjectCreated:Put",
             "s3": {"object": {"key": "pre/cells/Shop%3Aab/ltx/e1/0000/a+b.ltx", "size": 42}}},
            {"eventName": "s3:ObjectRemoved:Delete",
             "s3": {"object": {"key": "pre/cells/x/ltx/e1/0000/1.ltx"}}},
            {"eventName": "s3:ObjectCreated:Put",
             "s3": {"object": {"key": "other/cells/y.ltx", "size": 1}}},
        ]});
        let got = parse_s3_records(&serde_json::to_vec(&p).unwrap(), "pre/");
        assert_eq!(
            got,
            vec![Note::new("cells/Shop:ab/ltx/e1/0000/a b.ltx", 42)]
        );
    }

    #[test]
    fn test_events_and_garbage_ignored() {
        let t = br#"{"Service":"Amazon S3","Event":"s3:TestEvent","Bucket":"b"}"#;
        assert!(parse_s3_records(t, "").is_empty());
        assert!(parse_s3_records(b"not json", "").is_empty());
    }

    #[tokio::test]
    async fn mem_broker_redelivers_unacked() {
        let b = MemBroker::new();
        b.publish_all([Note::new("a", 1), Note::new("b", 2), Note::new("c", 3)]);
        assert_eq!(b.drain(2).await.unwrap().len(), 2);
        b.abandon().await;
        let again = b.drain(10).await.unwrap();
        assert_eq!(again.len(), 3);
        assert_eq!(again[0].key, "a");
        b.ack().await.unwrap();
        assert_eq!(b.unacked(), 0);
        assert_eq!(b.acked(), 3);
    }
}
