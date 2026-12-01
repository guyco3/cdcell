// Copyright 2026 Guy Cohen. Apache-2.0 license.

//! `FaultyStore`: an in-memory [`ObjectStore`] that records every
//! operation and fails on demand, for crash and retry tests.
//!
//! - **Op log**: every call (kind, key, whether it failed), in order.
//! - **Crash at op N**: op N and every op after it fail. With
//!   [`CrashMode::After`], op N is applied first and then reports an
//!   error (an ambiguous write: the client cannot tell it landed).
//! - **Transient errors**: the next `times` ops matching a kind and a key
//!   glob (`*` matches anything, `/` included) fail without effect.
//! - **Hooks**: run a closure against the backing store just before op N
//!   (a concurrent writer winning a race).
//!
//! [`FaultyStore::healthy`] is a fault-free view of the same objects, to
//! inspect what a crash left behind.

#![allow(dead_code)]

use std::fmt;
use std::ops::Range;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use bytes::Bytes;
use futures::stream::{self, BoxStream, StreamExt};
use object_store::memory::InMemory;
use object_store::path::Path;
use object_store::{
    GetOptions, GetResult, ListResult, MultipartUpload, ObjectMeta, ObjectStore, PutMode,
    PutMultipartOptions, PutOptions, PutPayload, PutResult, Result,
};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum OpKind {
    Get,
    /// Unconditional PUT.
    Put,
    /// Create-only PUT (If-None-Match).
    PutCreate,
    /// Conditional overwrite (If-Match).
    PutUpdate,
    Multipart,
    Delete,
    List,
    ListDelim,
    Copy,
}

impl OpKind {
    pub fn is_write(self) -> bool {
        matches!(
            self,
            OpKind::Put
                | OpKind::PutCreate
                | OpKind::PutUpdate
                | OpKind::Multipart
                | OpKind::Delete
                | OpKind::Copy
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Op {
    pub kind: OpKind,
    pub key: String,
    pub failed: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum CrashMode {
    /// Op N fails without effect.
    Before,
    /// Op N takes effect, then fails.
    After,
}

type Hook = Box<dyn FnOnce(&InMemory) + Send>;

struct Rule {
    kind: Option<OpKind>,
    glob: String,
    remaining: u32,
}

#[derive(Default)]
struct St {
    log: Vec<Op>,
    crash: Option<(usize, CrashMode)>,
    rules: Vec<Rule>,
    hooks: Vec<(usize, Hook)>,
}

pub struct FaultyStore {
    inner: Arc<InMemory>,
    st: Mutex<St>,
}

enum Gate {
    Run,
    RunThenFail,
    Fail,
}

/// `*` matches any run of characters.
pub fn glob_match(glob: &str, s: &str) -> bool {
    let parts: Vec<&str> = glob.split('*').collect();
    if parts.len() == 1 {
        return glob == s;
    }
    let (first, last) = (parts[0], parts[parts.len() - 1]);
    if !s.starts_with(first) || s.len() < first.len() + last.len() || !s.ends_with(last) {
        return false;
    }
    let mut rest = &s[first.len()..s.len() - last.len()];
    for p in &parts[1..parts.len() - 1] {
        match rest.find(p) {
            Some(i) => rest = &rest[i + p.len()..],
            None => return false,
        }
    }
    true
}

fn injected(op: &str, key: &str) -> object_store::Error {
    object_store::Error::Generic {
        store: "FaultyStore",
        source: format!("injected fault: {op} {key}").into(),
    }
}

impl FaultyStore {
    pub fn new() -> Arc<FaultyStore> {
        Arc::new(FaultyStore {
            inner: Arc::new(InMemory::new()),
            st: Mutex::new(St::default()),
        })
    }

    /// A fault-free, unlogged view of the same objects.
    pub fn healthy(&self) -> Arc<dyn ObjectStore> {
        self.inner.clone()
    }

    /// Op number `n` (0-based, counting from the start of the log) and all
    /// later ops fail.
    pub fn crash_at(&self, n: usize, mode: CrashMode) {
        self.st.lock().unwrap().crash = Some((n, mode));
    }

    /// Clears the crash (the "process" restarts).
    pub fn heal(&self) {
        self.st.lock().unwrap().crash = None;
    }

    /// The next `times` ops of `kind` (any kind: `None`) on keys matching
    /// `glob` fail without effect.
    pub fn fail_next(&self, kind: Option<OpKind>, glob: &str, times: u32) {
        self.st.lock().unwrap().rules.push(Rule {
            kind,
            glob: glob.to_string(),
            remaining: times,
        });
    }

    /// Runs `f` on the backing store just before op `n` executes.
    pub fn before_op(&self, n: usize, f: impl FnOnce(&InMemory) + Send + 'static) {
        self.st.lock().unwrap().hooks.push((n, Box::new(f)));
    }

    pub fn ops(&self) -> Vec<Op> {
        self.st.lock().unwrap().log.clone()
    }

    pub fn op_count(&self) -> usize {
        self.st.lock().unwrap().log.len()
    }

    /// Ops of `kind` whose key matches `glob`.
    pub fn count(&self, kind: OpKind, glob: &str) -> usize {
        self.ops()
            .iter()
            .filter(|o| o.kind == kind && glob_match(glob, &o.key))
            .count()
    }

    /// Ops logged from index `from` on.
    pub fn ops_since(&self, from: usize) -> Vec<Op> {
        self.ops()[from..].to_vec()
    }

    fn gate(&self, kind: OpKind, key: &str) -> Gate {
        let (gate, hook) = {
            let mut st = self.st.lock().unwrap();
            let idx = st.log.len();
            let mut gate = match st.crash {
                Some((n, CrashMode::After)) if idx == n => Gate::RunThenFail,
                Some((n, _)) if idx >= n => Gate::Fail,
                _ => Gate::Run,
            };
            if matches!(gate, Gate::Run) {
                if let Some(r) = st.rules.iter_mut().find(|r| {
                    r.remaining > 0 && r.kind.is_none_or(|k| k == kind) && glob_match(&r.glob, key)
                }) {
                    r.remaining -= 1;
                    gate = Gate::Fail;
                }
            }
            st.log.push(Op {
                kind,
                key: key.to_string(),
                failed: !matches!(gate, Gate::Run),
            });
            let hook = st
                .hooks
                .iter()
                .position(|(n, _)| *n == idx)
                .map(|i| st.hooks.remove(i).1);
            (gate, hook)
        };
        if let Some(h) = hook {
            h(&self.inner);
        }
        gate
    }

    async fn run<T, F>(&self, kind: OpKind, key: &str, f: F) -> Result<T>
    where
        F: std::future::Future<Output = Result<T>>,
    {
        match self.gate(kind, key) {
            Gate::Run => f.await,
            Gate::Fail => Err(injected(&format!("{kind:?}"), key)),
            Gate::RunThenFail => {
                let _ = f.await;
                Err(injected(&format!("{kind:?} (applied)"), key))
            }
        }
    }
}

impl fmt::Display for FaultyStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FaultyStore")
    }
}

impl fmt::Debug for FaultyStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "FaultyStore({} ops)", self.op_count())
    }
}

#[async_trait]
impl ObjectStore for FaultyStore {
    async fn put_opts(
        &self,
        location: &Path,
        payload: PutPayload,
        opts: PutOptions,
    ) -> Result<PutResult> {
        let kind = match opts.mode {
            PutMode::Overwrite => OpKind::Put,
            PutMode::Create => OpKind::PutCreate,
            PutMode::Update(_) => OpKind::PutUpdate,
        };
        self.run(
            kind,
            location.as_ref(),
            self.inner.put_opts(location, payload, opts),
        )
        .await
    }

    async fn put_multipart_opts(
        &self,
        location: &Path,
        opts: PutMultipartOptions,
    ) -> Result<Box<dyn MultipartUpload>> {
        self.run(
            OpKind::Multipart,
            location.as_ref(),
            self.inner.put_multipart_opts(location, opts),
        )
        .await
    }

    async fn get_opts(&self, location: &Path, options: GetOptions) -> Result<GetResult> {
        self.run(
            OpKind::Get,
            location.as_ref(),
            self.inner.get_opts(location, options),
        )
        .await
    }

    async fn get_range(&self, location: &Path, range: Range<u64>) -> Result<Bytes> {
        self.run(
            OpKind::Get,
            location.as_ref(),
            self.inner.get_range(location, range),
        )
        .await
    }

    async fn head(&self, location: &Path) -> Result<ObjectMeta> {
        self.run(OpKind::Get, location.as_ref(), self.inner.head(location))
            .await
    }

    async fn delete(&self, location: &Path) -> Result<()> {
        self.run(
            OpKind::Delete,
            location.as_ref(),
            self.inner.delete(location),
        )
        .await
    }

    fn list(&self, prefix: Option<&Path>) -> BoxStream<'static, Result<ObjectMeta>> {
        let key = prefix.map_or(String::new(), |p| p.to_string());
        match self.gate(OpKind::List, &key) {
            Gate::Run => self.inner.list(prefix),
            _ => stream::once(async move { Err(injected("List", &key)) }).boxed(),
        }
    }

    fn list_with_offset(
        &self,
        prefix: Option<&Path>,
        offset: &Path,
    ) -> BoxStream<'static, Result<ObjectMeta>> {
        let key = prefix.map_or(String::new(), |p| p.to_string());
        match self.gate(OpKind::List, &key) {
            Gate::Run => self.inner.list_with_offset(prefix, offset),
            _ => stream::once(async move { Err(injected("List", &key)) }).boxed(),
        }
    }

    async fn list_with_delimiter(&self, prefix: Option<&Path>) -> Result<ListResult> {
        let key = prefix.map_or(String::new(), |p| p.to_string());
        self.run(
            OpKind::ListDelim,
            &key,
            self.inner.list_with_delimiter(prefix),
        )
        .await
    }

    async fn copy(&self, from: &Path, to: &Path) -> Result<()> {
        self.run(OpKind::Copy, to.as_ref(), self.inner.copy(from, to))
            .await
    }

    async fn copy_if_not_exists(&self, from: &Path, to: &Path) -> Result<()> {
        self.run(
            OpKind::Copy,
            to.as_ref(),
            self.inner.copy_if_not_exists(from, to),
        )
        .await
    }
}
