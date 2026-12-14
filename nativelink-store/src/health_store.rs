// Copyright 2026 The NativeLink fork (fsla-routing) authors. All rights reserved.
//
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    See LICENSE file for details
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A TIER WITH A HEALTH STATE (`StoreSpec::Health`): while it is down it is
//! absent -- nothing is present in it, nothing is read from it, a write to it
//! is skipped and never replayed -- so a store composed over such tiers
//! answers from the live ones whatever one of them does.

use core::future::Future;
use core::pin::Pin;
use core::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use core::time::Duration;
use std::sync::{Arc, Weak};
use std::time::Instant;

use async_trait::async_trait;
use nativelink_config::stores::{HealthSpec, StoreSpec};
use nativelink_error::{Code, Error, make_err};
use nativelink_metric::MetricsComponent;
use nativelink_util::background_spawn;
use nativelink_util::buf_channel::{
    DropCloserReadHalf, DropCloserWriteHalf, make_buf_channel_pair,
};
use nativelink_util::common::DigestInfo;
use nativelink_util::health_utils::{HealthStatusIndicator, default_health_status_indicator};
use nativelink_util::store_trait::{
    RemoveCallback, Store, StoreDriver, StoreKey, StoreLike, UploadSizeInfo,
};
use parking_lot::{Mutex, RwLock};
use tracing::{info, warn};

use crate::default_store_factory::store_factory;
use crate::store_manager::StoreManager;

/// A write that moved every byte gets this many timeouts to be committed: a
/// local disk's sync under load is slow, not down.
const COMMIT_GRACE: u32 = 6;

/// Whether an error is the tier's own (it is down), not the answer about one
/// key. A caller that goes away drops its call, which never comes back as an
/// error, so a `Cancelled` from the tier is the tier's: a gRPC tier answers so
/// when the connection under the call closes (a refused port's connection
/// given up), and that is no answer.
pub const fn is_fault(error: &Error) -> bool {
    !matches!(
        error.code,
        Code::Ok
            | Code::NotFound
            | Code::InvalidArgument
            | Code::OutOfRange
            | Code::AlreadyExists
            | Code::FailedPrecondition
    )
}

#[derive(Debug, Default)]
struct State {
    /// Since when the tier is down, and why; None while it is up.
    down: Option<(Instant, String)>,
    /// When the next background probe of a down tier is due.
    probe_at: Option<Instant>,
}

#[derive(Debug, MetricsComponent)]
pub struct HealthStore {
    /// The tier; None while it could not be made (it was unreachable when the
    /// server started), until a probe makes it (`rebuild`).
    backend: RwLock<Option<Store>>,
    /// How a tier that could not be made is made again by a probe: its spec
    /// and the server's stores (held for the server's life: the stores are
    /// the server's, and a ref store in the spec resolves there).
    rebuild: Option<(StoreSpec, Arc<StoreManager>)>,
    #[metric(help = "The tier's name")]
    name: String,
    timeout: Option<Duration>,
    recheck: Duration,
    state: Mutex<State>,
    /// Whether a probe set off by an abandoned call is running.
    probing_abandoned: AtomicBool,
    weak_self: Weak<Self>,
    #[metric(help = "Times the tier went down.")]
    faults: AtomicU64,
    #[metric(help = "Existence checks answered absent while the tier was down.")]
    absent_checks: AtomicU64,
    #[metric(help = "Reads answered NotFound while the tier was down.")]
    absent_reads: AtomicU64,
    #[metric(help = "Writes skipped (drained, never replayed) while the tier was down.")]
    skipped_writes: AtomicU64,
    #[metric(help = "Calls whose caller gave up before the tier answered.")]
    abandoned_calls: AtomicU64,
}

/// A call handed to the tier, until the tier gives its outcome (`settle`).
/// One its caller gives up first -- dropped, or its own stream broken --
/// leaves a probe behind, bounded by the timeout. A caller whose deadline is
/// shorter than the timeout (Bazel's `--remote_timeout`, 60 s by default)
/// drops the call and its timer with it, so without the probe a tier that
/// never answers stays up for every caller and each of them waits out its own
/// deadline on it.
struct Admitted<'a> {
    store: &'a HealthStore,
    call: &'static str,
    settled: bool,
}

impl Admitted<'_> {
    const fn settle(&mut self) {
        self.settled = true;
    }
}

impl Drop for Admitted<'_> {
    fn drop(&mut self) {
        if !self.settled {
            self.store.probe_abandoned(self.call);
        }
    }
}

/// Where a forwarded stream failed: at the tier, at the caller, or by moving
/// nothing for the timeout.
enum Broke {
    Tier(Error),
    Caller(Error),
    Stalled,
    Uncommitted,
}

impl HealthStore {
    pub fn new(spec: &HealthSpec, backend: Store) -> Arc<Self> {
        let down = spec
            .start_down
            .then(|| "it starts down until a probe answers (start_down)".to_string());
        Self::make(spec, Some(backend), None, down)
    }

    /// A tier whose store could not be made (`why`): down from the start, made
    /// again by its probes from `spec.backend` with `store_manager`'s stores.
    pub fn new_unbuilt(
        spec: &HealthSpec,
        store_manager: Arc<StoreManager>,
        why: &Error,
    ) -> Arc<Self> {
        Self::make(
            spec,
            None,
            Some((spec.backend.clone(), store_manager)),
            Some(format!(
                "its store could not be made: {}",
                why.message_string()
            )),
        )
    }

    fn make(
        spec: &HealthSpec,
        backend: Option<Store>,
        rebuild: Option<(StoreSpec, Arc<StoreManager>)>,
        down: Option<String>,
    ) -> Arc<Self> {
        let this = Arc::new_cyclic(|weak_self| Self {
            weak_self: weak_self.clone(),
            backend: RwLock::new(backend),
            rebuild,
            name: if spec.name.is_empty() {
                "health".to_string()
            } else {
                spec.name.clone()
            },
            timeout: (spec.timeout_s != 0).then(|| Duration::from_secs(spec.timeout_s)),
            recheck: Duration::from_secs(spec.recheck_s.max(1)),
            state: Mutex::new(State::default()),
            probing_abandoned: AtomicBool::new(false),
            faults: AtomicU64::new(0),
            absent_checks: AtomicU64::new(0),
            absent_reads: AtomicU64::new(0),
            skipped_writes: AtomicU64::new(0),
            abandoned_calls: AtomicU64::new(0),
        });
        if let Some(why) = down {
            this.fault(&why);
            // Its first probe is due at once: the first call sets it off.
            this.state.lock().probe_at = Some(Instant::now());
        }
        this
    }

    fn backend(&self) -> Option<Store> {
        self.backend.read().clone()
    }

    /// The tier's name.
    pub fn name(&self) -> &str {
        &self.name
    }

    /// Whether the tier is up (not down).
    pub fn is_up(&self) -> bool {
        self.state.lock().down.is_none()
    }

    /// Why the tier is down, or None while it is up.
    pub fn down_why(&self) -> Option<String> {
        self.state.lock().down.as_ref().map(|(_, why)| why.clone())
    }

    /// Whether a call goes to the backend: only while the tier is up. While it
    /// is down every call is answered absent at once, and once its recheck is
    /// due a probe in the background asks the tier, so no caller waits on a
    /// tier that does not answer.
    fn admit(&self) -> Option<Store> {
        let mut state = self.state.lock();
        if state.down.is_none() {
            return self.backend();
        }
        let now = Instant::now();
        if state.probe_at.is_some_and(|at| now >= at) {
            state.probe_at = Some(now + self.recheck);
            if let Some(this) = self.weak_self.upgrade() {
                background_spawn!("health_probe", async move { this.probe().await });
            }
        }
        None
    }

    /// A call admitted to the tier, watched until it settles.
    const fn admitted(&self, call: &'static str) -> Admitted<'_> {
        Admitted {
            store: self,
            call,
            settled: false,
        }
    }

    /// A call's caller gave up before the tier answered: a probe in the
    /// background, which no caller can drop, decides within the timeout
    /// whether the tier is down. One such probe runs at a time.
    fn probe_abandoned(&self, call: &str) {
        self.abandoned_calls.fetch_add(1, Ordering::Relaxed);
        if !self.is_up() || self.probing_abandoned.swap(true, Ordering::AcqRel) {
            return;
        }
        let Some(this) = self.weak_self.upgrade() else {
            self.probing_abandoned.store(false, Ordering::Release);
            return;
        };
        info!(
            tier = self.name,
            call,
            timeout = ?self.timeout,
            "health: a call's caller gave up before the tier answered; a probe decides within the timeout whether the tier is down"
        );
        background_spawn!("health_probe_abandoned", async move {
            this.probe().await;
            this.probing_abandoned.store(false, Ordering::Release);
        });
    }

    /// One existence check of one key, bounded by the timeout: an answer
    /// brings the tier back, a fault keeps it down.
    async fn probe(&self) {
        let backend = match self.backend() {
            Some(backend) => backend,
            None => match self.made().await {
                Ok(backend) => backend,
                Err(error) => {
                    self.fault(&format!(
                        "its store could not be made: {}",
                        error.message_string()
                    ));
                    return;
                }
            },
        };
        let key = DigestInfo::new([0x5a; 32], 1);
        match self.within(backend.has(key)).await {
            Ok(_) => self.answered(),
            Err(Some(error)) if !is_fault(&error) => self.answered(),
            Err(error) => self.fault(&error.map_or_else(
                || format!("a probe had no answer in {:?}", self.timeout),
                |e| e.message_string(),
            )),
        }
    }

    /// The tier's store made again (`rebuild`), within the timeout.
    async fn made(&self) -> Result<Store, Error> {
        let Some((spec, manager)) = &self.rebuild else {
            return Err(make_err!(
                Code::Internal,
                "tier '{}' has no store",
                self.name
            ));
        };
        let made = async {
            let store = store_factory(spec, manager, None).await?;
            store.clone().into_inner().post_init().await?;
            Ok::<_, Error>(store)
        };
        let store = self.within(made).await.map_err(|error| {
            error.unwrap_or_else(|| {
                make_err!(
                    Code::DeadlineExceeded,
                    "making its store took past {:?}",
                    self.timeout
                )
            })
        })?;
        *self.backend.write() = Some(store.clone());
        Ok(store)
    }

    /// The tier is down: absent until a probe finds it answering.
    fn fault(&self, why: &str) {
        let mut state = self.state.lock();
        state.probe_at = Some(Instant::now() + self.recheck);
        if let Some((since, _)) = &state.down {
            info!(
                tier = self.name,
                why,
                down_s = since.elapsed().as_secs(),
                "health: the tier is still down (a probe, or a call begun before it went down, failed)"
            );
        } else {
            self.faults.fetch_add(1, Ordering::Relaxed);
            warn!(
                tier = self.name,
                why,
                recheck_s = self.recheck.as_secs(),
                "health: the tier is down, absent from reads, writes and presence until it answers again"
            );
            state.down = Some((Instant::now(), why.to_string()));
        }
    }

    /// The tier answered: up, as it is (no resync).
    fn answered(&self) {
        let mut state = self.state.lock();
        if let Some((since, _)) = state.down.take() {
            state.probe_at = None;
            info!(
                tier = self.name,
                down_s = since.elapsed().as_secs(),
                "health: the tier answers again and rejoins as it is (no resync; writes skipped while it was down are not replayed)"
            );
        }
    }

    fn absent(&self, what: &str) -> Error {
        let why = self.down_why().unwrap_or_default();
        make_err!(
            Code::NotFound,
            "tier '{}' is down ({why}): {what} answered absent",
            self.name
        )
    }

    /// A stream's next chunk within the timeout.
    async fn within<T>(
        &self,
        step: impl Future<Output = Result<T, Error>>,
    ) -> Result<T, Option<Error>> {
        match self.timeout {
            None => step.await.map_err(Some),
            Some(limit) => match tokio::time::timeout(limit, step).await {
                Ok(answer) => answer.map_err(Some),
                Err(_) => Err(None),
            },
        }
    }
}

#[async_trait]
impl StoreDriver for HealthStore {
    async fn post_init(self: Arc<Self>) -> Result<(), Error> {
        match self.backend() {
            Some(backend) => backend.into_inner().post_init().await,
            None => Ok(()),
        }
    }

    async fn has_with_results(
        self: Pin<&Self>,
        keys: &[StoreKey<'_>],
        results: &mut [Option<u64>],
    ) -> Result<(), Error> {
        let Some(backend) = self.admit() else {
            self.absent_checks.fetch_add(1, Ordering::Relaxed);
            results.fill(None);
            return Ok(());
        };
        let mut admitted = self.admitted("an existence check");
        let answer = self.within(backend.has_with_results(keys, results)).await;
        admitted.settle();
        match answer {
            Ok(()) => {
                self.answered();
                Ok(())
            }
            Err(Some(error)) if !is_fault(&error) => Err(error),
            Err(error) => {
                self.fault(&error.map_or_else(
                    || format!("an existence check had no answer in {:?}", self.timeout),
                    |e| e.message_string(),
                ));
                self.absent_checks.fetch_add(1, Ordering::Relaxed);
                results.fill(None);
                Ok(())
            }
        }
    }

    async fn update(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        mut reader: DropCloserReadHalf,
        size_info: UploadSizeInfo,
    ) -> Result<u64, Error> {
        let Some(backend) = self.admit() else {
            self.skipped_writes.fetch_add(1, Ordering::Relaxed);
            return reader.drain().await;
        };
        let mut admitted = self.admitted("a write");
        let (mut tx, rx) = make_buf_channel_pair();
        let mut sent: u64 = 0;
        let write = async move { backend.update(key.borrow(), rx, size_info).await };
        let feed = async {
            loop {
                let chunk = reader.recv().await.map_err(Broke::Caller)?;
                if chunk.is_empty() {
                    tx.send_eof().map_err(Broke::Tier)?;
                    return Ok::<_, Broke>(());
                }
                let len = chunk.len() as u64;
                match self.within(tx.send(chunk)).await {
                    Ok(()) => sent += len,
                    Err(Some(error)) => return Err(Broke::Tier(error)),
                    Err(None) => return Err(Broke::Stalled),
                }
            }
        };
        // The write ends when the tier says so; once the whole stream is fed,
        // it gets `COMMIT_GRACE` timeouts more to say so (a tier that took
        // every byte and never answers is down too).
        let outcome = async {
            let mut write = core::pin::pin!(write);
            let mut feed = core::pin::pin!(feed);
            let mut all_fed = false;
            loop {
                tokio::select! {
                    written = &mut write => return written.map_err(Broke::Tier),
                    result = &mut feed, if !all_fed => {
                        result?;
                        all_fed = true;
                    }
                    () = tokio::time::sleep(self.timeout.unwrap_or_default() * COMMIT_GRACE),
                        if all_fed && self.timeout.is_some() => return Err(Broke::Uncommitted),
                }
            }
        }
        .await;
        // A caller whose stream broke leaves the tier's state unknown: the
        // call stays unsettled and its drop sets off a probe.
        if !matches!(outcome, Err(Broke::Caller(_))) {
            admitted.settle();
        }
        let why = match outcome {
            Ok(size) => {
                self.answered();
                return Ok(size);
            }
            Err(Broke::Caller(error)) => return Err(error),
            Err(Broke::Tier(error)) if !is_fault(&error) => return Err(error),
            Err(Broke::Tier(error)) => error.message_string(),
            Err(Broke::Stalled) => format!("a write moved nothing for {:?}", self.timeout),
            Err(Broke::Uncommitted) => format!(
                "a write took every byte and was not committed in {:?}",
                self.timeout.unwrap_or_default() * COMMIT_GRACE
            ),
        };
        // The tier is down mid-write: the write is skipped, the rest of the
        // caller's stream drained, as for a write that found it down.
        self.fault(&why);
        self.skipped_writes.fetch_add(1, Ordering::Relaxed);
        Ok(sent + reader.drain().await?)
    }

    async fn get_part(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        writer: &mut DropCloserWriteHalf,
        offset: u64,
        length: Option<u64>,
    ) -> Result<(), Error> {
        let Some(backend) = self.admit() else {
            self.absent_reads.fetch_add(1, Ordering::Relaxed);
            return Err(self.absent("a read"));
        };
        let mut admitted = self.admitted("a read");
        let (mut tx, mut rx) = make_buf_channel_pair();
        let read_key = key.borrow().into_owned();
        // The writer half lives inside the read, so a read that ends early
        // closes the channel as it returns.
        let read = async move {
            backend
                .get_part(read_key, &mut tx, offset, length)
                .await
                .map_err(Broke::Tier)
        };
        let forward = async {
            loop {
                let chunk = match self.within(rx.recv()).await {
                    Ok(chunk) => chunk,
                    Err(Some(error)) => return Err(Broke::Tier(error)),
                    Err(None) => return Err(Broke::Stalled),
                };
                if chunk.is_empty() {
                    return writer.send_eof().map_err(Broke::Caller);
                }
                writer.send(chunk).await.map_err(Broke::Caller)?;
            }
        };
        let outcome = tokio::try_join!(read, forward);
        if !matches!(outcome, Err(Broke::Caller(_))) {
            admitted.settle();
        }
        let why = match outcome {
            Ok(((), ())) => {
                self.answered();
                return Ok(());
            }
            Err(Broke::Caller(error)) => return Err(error),
            Err(Broke::Tier(error)) if !is_fault(&error) => {
                // An answer about this key: the tier is up.
                self.answered();
                return Err(error);
            }
            Err(Broke::Tier(error)) => error.message_string(),
            Err(Broke::Stalled | Broke::Uncommitted) => {
                format!("a read moved nothing for {:?}", self.timeout)
            }
        };
        self.fault(&why);
        self.absent_reads.fetch_add(1, Ordering::Relaxed);
        // NotFound, so a composition falls through to (or resumes from) its
        // next tier.
        Err(self.absent("a read"))
    }

    async fn remove(self: Pin<&Self>, key: StoreKey<'_>) -> Result<bool, Error> {
        match self.backend() {
            Some(backend) if self.is_up() => backend.as_store_driver_pin().remove(key).await,
            _ => Ok(false),
        }
    }

    async fn remove_cached(self: Pin<&Self>, key: StoreKey<'_>) -> Result<bool, Error> {
        match self.backend() {
            Some(backend) if self.is_up() => backend.as_store_driver_pin().remove_cached(key).await,
            _ => Ok(false),
        }
    }

    fn max_upload_size(&self) -> u64 {
        self.backend().map_or(u64::MAX, |backend| {
            backend.as_store_driver().max_upload_size()
        })
    }

    fn inner_store(&self, _key: Option<StoreKey>) -> &'_ dyn StoreDriver {
        self
    }

    fn as_any<'a>(&'a self) -> &'a (dyn core::any::Any + Sync + Send + 'static) {
        self
    }

    fn as_any_arc(self: Arc<Self>) -> Arc<dyn core::any::Any + Sync + Send + 'static> {
        self
    }

    fn register_remove_callback(self: Arc<Self>, callback: RemoveCallback) -> Result<(), Error> {
        // A tier made later by a probe registers none: its removals are not
        // reported (a cache tier's evictions; the tier stays correct).
        match self.backend() {
            Some(backend) => backend.register_remove_callback(callback),
            None => Ok(()),
        }
    }
}

default_health_status_indicator!(HealthStore);
