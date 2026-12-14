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

use core::pin::Pin;
use core::sync::atomic::{AtomicU8, AtomicUsize, Ordering};
use core::time::Duration;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use nativelink_config::stores::{FastSlowSpec, HealthSpec, MemorySpec, StoreDirection, StoreSpec};
use nativelink_error::{Code, Error, make_err};
use nativelink_macro::nativelink_test;
use nativelink_metric::MetricsComponent;
use nativelink_store::fast_slow_store::FastSlowStore;
use nativelink_store::health_store::HealthStore;
use nativelink_store::memory_store::MemoryStore;
use nativelink_util::buf_channel::{DropCloserReadHalf, DropCloserWriteHalf};
use nativelink_util::common::DigestInfo;
use nativelink_util::health_utils::{HealthStatusIndicator, default_health_status_indicator};
use nativelink_util::store_trait::{
    RemoveCallback, Store, StoreDriver, StoreKey, StoreLike, UploadSizeInfo,
};
use pretty_assertions::assert_eq;

const UP: u8 = 0;
const FAILING: u8 = 1;
const HANGING: u8 = 2;
const CANCELLED: u8 = 3;
const SLOW: u8 = 4;

/// How long a `SLOW` tier takes to answer.
const SLOW_ANSWER: Duration = Duration::from_millis(300);

/// A tier that can be made to fail (Unavailable), to hang, to answer
/// Cancelled (a gRPC tier whose connection closed under the call) or to
/// answer late, counting the calls that reach it.
#[derive(MetricsComponent)]
struct Switchable {
    inner: Arc<MemoryStore>,
    mode: AtomicU8,
    calls: AtomicUsize,
}

impl Switchable {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: MemoryStore::new(&MemorySpec::default()),
            mode: AtomicU8::new(UP),
            calls: AtomicUsize::new(0),
        })
    }

    fn set(&self, mode: u8) {
        self.mode.store(mode, Ordering::SeqCst);
    }

    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }

    async fn gate(&self) -> Result<(), Error> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        match self.mode.load(Ordering::SeqCst) {
            FAILING => Err(make_err!(Code::Unavailable, "the tier is unreachable")),
            HANGING => futures::future::pending().await,
            CANCELLED => Err(make_err!(
                Code::Cancelled,
                "operation was canceled: connection closed"
            )),
            SLOW => {
                tokio::time::sleep(SLOW_ANSWER).await;
                Ok(())
            }
            _ => Ok(()),
        }
    }
}

#[async_trait]
impl StoreDriver for Switchable {
    async fn post_init(self: Arc<Self>) -> Result<(), Error> {
        Ok(())
    }

    async fn has_with_results(
        self: Pin<&Self>,
        keys: &[StoreKey<'_>],
        results: &mut [Option<u64>],
    ) -> Result<(), Error> {
        self.gate().await?;
        Pin::new(self.inner.as_ref())
            .has_with_results(keys, results)
            .await
    }

    async fn update(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        reader: DropCloserReadHalf,
        size_info: UploadSizeInfo,
    ) -> Result<u64, Error> {
        self.gate().await?;
        Pin::new(self.inner.as_ref())
            .update(key, reader, size_info)
            .await
    }

    async fn get_part(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        writer: &mut DropCloserWriteHalf,
        offset: u64,
        length: Option<u64>,
    ) -> Result<(), Error> {
        self.gate().await?;
        Pin::new(self.inner.as_ref())
            .get_part(key, writer, offset, length)
            .await
    }

    fn inner_store(&self, _key: Option<StoreKey>) -> &'_ dyn StoreDriver {
        self
    }

    fn as_any(&self) -> &(dyn core::any::Any + Sync + Send + 'static) {
        self
    }

    fn as_any_arc(self: Arc<Self>) -> Arc<dyn core::any::Any + Sync + Send + 'static> {
        self
    }

    fn register_remove_callback(self: Arc<Self>, _callback: RemoveCallback) -> Result<(), Error> {
        Ok(())
    }
}

default_health_status_indicator!(Switchable);

fn health_over(
    backend: &Arc<Switchable>,
    timeout_s: u64,
    recheck_s: u64,
) -> (Store, Arc<HealthStore>) {
    let health = HealthStore::new(
        &HealthSpec {
            name: "tier".to_string(),
            backend: StoreSpec::Memory(MemorySpec::default()),
            timeout_s,
            recheck_s,
            start_down: false,
        },
        Store::new(backend.clone()),
    );
    (Store::new(health.clone()), health)
}

const fn digest_of(data: &[u8], seed: u8) -> DigestInfo {
    DigestInfo::new([seed; 32], data.len() as u64)
}

const DATA: &[u8] = b"a blob the tier holds";

#[nativelink_test]
async fn an_up_tier_passes_every_call_through() -> Result<(), Error> {
    let backend = Switchable::new();
    let (store, health) = health_over(&backend, 5, 30);
    let digest = digest_of(DATA, 1);
    store
        .update_oneshot(digest, Bytes::from_static(DATA))
        .await?;
    assert_eq!(store.has(digest).await?, Some(DATA.len() as u64));
    assert_eq!(
        store.get_part_unchunked(digest, 0, None).await?,
        Bytes::from_static(DATA)
    );
    // A key the tier lacks is an answer, not a fault.
    let other = digest_of(DATA, 2);
    assert_eq!(
        store
            .get_part_unchunked(other, 0, None)
            .await
            .unwrap_err()
            .code,
        Code::NotFound
    );
    assert!(health.is_up());
    assert_eq!(health.down_why(), None);
    Ok(())
}

#[nativelink_test]
async fn a_failing_tier_is_absent_and_never_fails_a_call() -> Result<(), Error> {
    let backend = Switchable::new();
    let (store, health) = health_over(&backend, 5, 30);
    let held = digest_of(DATA, 1);
    store.update_oneshot(held, Bytes::from_static(DATA)).await?;
    backend.set(FAILING);
    // The existence check that finds it failing answers absent, not an error.
    assert_eq!(store.has(held).await?, None);
    assert!(!health.is_up());
    assert!(health.down_why().unwrap().contains("unreachable"));
    let calls = backend.calls();
    // While down nothing reaches it: absent, NotFound, a skipped write.
    assert_eq!(store.has(held).await?, None);
    let read = store.get_part_unchunked(held, 0, None).await.unwrap_err();
    assert_eq!(read.code, Code::NotFound, "{read:?}");
    let skipped = digest_of(DATA, 3);
    store
        .update_oneshot(skipped, Bytes::from_static(DATA))
        .await?;
    assert_eq!(
        backend.calls(),
        calls,
        "a down tier is never called before its recheck"
    );
    Ok(())
}

#[nativelink_test]
async fn a_down_tier_keeps_no_caller_waiting_while_it_is_probed() -> Result<(), Error> {
    let backend = Switchable::new();
    let (store, health) = health_over(&backend, 1, 1);
    let digest = digest_of(DATA, 1);
    backend.set(HANGING);
    assert_eq!(store.has(digest).await?, None);
    assert!(!health.is_up());
    tokio::time::sleep(Duration::from_millis(1100)).await;
    // The recheck is due and the tier still hangs: the probe waits on it,
    // never a caller.
    let started = std::time::Instant::now();
    for _ in 0..5 {
        assert_eq!(store.has(digest).await?, None);
    }
    assert!(
        started.elapsed() < Duration::from_millis(200),
        "{:?}",
        started.elapsed()
    );
    Ok(())
}

// A tier declared `start_down` (a box's own disk, usually away) is absent
// from its first call, which waits on nothing; its probe brings it in.
#[nativelink_test]
async fn a_tier_that_starts_down_keeps_no_caller_waiting_and_joins_on_its_probe()
-> Result<(), Error> {
    let backend = Switchable::new();
    backend.set(HANGING);
    let health = HealthStore::new(
        &HealthSpec {
            name: "box disk".to_string(),
            backend: StoreSpec::Memory(MemorySpec::default()),
            timeout_s: 30,
            recheck_s: 1,
            start_down: true,
        },
        Store::new(backend.clone()),
    );
    let store = Store::new(health.clone());
    assert!(!health.is_up());
    let digest = digest_of(DATA, 1);
    let started = std::time::Instant::now();
    assert_eq!(store.has(digest).await?, None);
    assert!(
        started.elapsed() < Duration::from_millis(200),
        "{:?}",
        started.elapsed()
    );
    // The box comes up: within a recheck a probe finds it and it joins.
    backend.set(UP);
    for _ in 0..40 {
        if health.is_up() {
            break;
        }
        let _ = store.has(digest).await?;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(health.is_up());
    store
        .update_oneshot(digest, Bytes::from_static(DATA))
        .await?;
    assert_eq!(store.has(digest).await?, Some(DATA.len() as u64));
    Ok(())
}

#[nativelink_test]
async fn a_hanging_tier_is_down_after_its_timeout() -> Result<(), Error> {
    let backend = Switchable::new();
    let (store, health) = health_over(&backend, 1, 30);
    let digest = digest_of(DATA, 1);
    backend.set(HANGING);
    let started = std::time::Instant::now();
    assert_eq!(store.has(digest).await?, None);
    assert!(started.elapsed() < Duration::from_secs(5));
    assert!(!health.is_up());
    // A write to a tier that hangs mid-write is skipped too, the stream
    // drained, the write reported done.
    backend.set(UP);
    let (store, health) = health_over(&backend, 1, 30);
    backend.set(HANGING);
    store
        .update_oneshot(digest, Bytes::from_static(DATA))
        .await?;
    assert!(!health.is_up());
    Ok(())
}

#[nativelink_test]
async fn a_tier_rejoins_as_it_is_with_no_resync() -> Result<(), Error> {
    let backend = Switchable::new();
    let (store, health) = health_over(&backend, 5, 1);
    let before = digest_of(DATA, 1);
    store
        .update_oneshot(before, Bytes::from_static(DATA))
        .await?;
    backend.set(FAILING);
    assert_eq!(store.has(before).await?, None);
    let while_down = digest_of(DATA, 2);
    store
        .update_oneshot(while_down, Bytes::from_static(DATA))
        .await?;
    backend.set(UP);
    tokio::time::sleep(Duration::from_millis(1100)).await;
    // A call once the recheck is due is still answered absent at once; it
    // sets off the probe in the background, which finds the tier answering.
    assert_eq!(store.has(before).await?, None);
    for _ in 0..100 {
        if health.is_up() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(health.is_up(), "the probe brought it back");
    // It answers as it is: what it held before, never what was skipped while
    // it was down.
    assert_eq!(store.has(before).await?, Some(DATA.len() as u64));
    assert_eq!(health.down_why(), None);
    assert_eq!(store.has(while_down).await?, None);
    Ok(())
}

fn fast_slow(fast: Store, slow: Store, slow_direction: StoreDirection, union: bool) -> Store {
    let spec = FastSlowSpec {
        fast: StoreSpec::Memory(MemorySpec::default()),
        slow: StoreSpec::Memory(MemorySpec::default()),
        fast_direction: StoreDirection::default(),
        slow_direction,
        bypass_dedup_threshold_bytes: 0,
        has_slow_write_wait_timeout_s: 0,
        leader_inactivity_timeout_s: 0,
    };
    Store::new(if union {
        FastSlowStore::new_union(&spec, fast, slow)
    } else {
        FastSlowStore::new(&spec, fast, slow)
    })
}

#[nativelink_test]
async fn a_union_store_counts_either_tier_whatever_the_slow_direction() -> Result<(), Error> {
    let fast = Store::new(MemoryStore::new(&MemorySpec::default()));
    let slow = Store::new(MemoryStore::new(&MemorySpec::default()));
    let only_fast = digest_of(DATA, 1);
    let only_slow = digest_of(DATA, 2);
    fast.update_oneshot(only_fast, Bytes::from_static(DATA))
        .await?;
    slow.update_oneshot(only_slow, Bytes::from_static(DATA))
        .await?;
    let plain = fast_slow(fast.clone(), slow.clone(), StoreDirection::Both, false);
    let union = fast_slow(fast.clone(), slow.clone(), StoreDirection::Both, true);
    // A writable slow store alone answers a plain fast_slow's presence.
    assert_eq!(plain.has(only_fast).await?, None);
    assert_eq!(plain.has(only_slow).await?, Some(DATA.len() as u64));
    // Either tier answers a union's.
    assert_eq!(union.has(only_fast).await?, Some(DATA.len() as u64));
    assert_eq!(union.has(only_slow).await?, Some(DATA.len() as u64));
    assert_eq!(union.has(digest_of(DATA, 3)).await?, None);
    Ok(())
}

#[nativelink_test]
async fn a_union_over_a_down_tier_answers_from_the_live_one() -> Result<(), Error> {
    let backend = Switchable::new();
    let (down, health) = health_over(&backend, 5, 30);
    let live = Store::new(MemoryStore::new(&MemorySpec::default()));
    let union = fast_slow(live.clone(), down.clone(), StoreDirection::Both, true);
    let both = digest_of(DATA, 1);
    union.update_oneshot(both, Bytes::from_static(DATA)).await?;
    assert_eq!(
        down.has(both).await?,
        Some(DATA.len() as u64),
        "written to both tiers"
    );
    backend.set(FAILING);
    // Presence, reads and writes go on from the live tier.
    let written = digest_of(DATA, 2);
    union
        .update_oneshot(written, Bytes::from_static(DATA))
        .await?;
    assert!(!health.is_up());
    assert_eq!(union.has(both).await?, Some(DATA.len() as u64));
    assert_eq!(union.has(written).await?, Some(DATA.len() as u64));
    assert_eq!(
        union.get_part_unchunked(written, 0, None).await?,
        Bytes::from_static(DATA)
    );
    // A blob only the down tier holds is absent.
    let only_down = digest_of(DATA, 3);
    backend
        .inner
        .update_oneshot(only_down, Bytes::from_static(DATA))
        .await?;
    assert_eq!(union.has(only_down).await?, None);
    Ok(())
}

// A tier whose store cannot be made when the server starts (its disk is not
// readable) is down from the start, never the server's failure; once the disk
// is back a probe makes the store and the tier rejoins.
#[nativelink_test]
async fn a_tier_that_cannot_be_made_at_start_is_down_until_a_probe_makes_it() -> Result<(), Error> {
    use std::os::unix::fs::PermissionsExt;

    use nativelink_config::stores::FilesystemSpec;
    use nativelink_store::default_store_factory::store_factory;
    use nativelink_store::store_manager::StoreManager;
    use nativelink_util::common::make_temp_path;

    let root = std::path::PathBuf::from(make_temp_path("health_unbuilt"));
    std::fs::create_dir_all(root.join("cas"))?;
    std::fs::create_dir_all(root.join("tmp"))?;
    std::fs::set_permissions(root.join("cas"), std::fs::Permissions::from_mode(0o000))?;
    let spec = StoreSpec::Health(Box::new(HealthSpec {
        name: "disk".to_string(),
        backend: StoreSpec::Filesystem(FilesystemSpec {
            content_path: root.join("cas").join("sub").to_string_lossy().into_owned(),
            temp_path: root.join("tmp").to_string_lossy().into_owned(),
            ..FilesystemSpec::default()
        }),
        timeout_s: 5,
        recheck_s: 1,
        start_down: false,
    }));
    let manager = Arc::new(StoreManager::new());
    let store = store_factory(&spec, &manager, None).await?;
    let health = store
        .inner_store(None::<StoreKey>)
        .as_any()
        .downcast_ref::<HealthStore>()
        .expect("a health store");
    assert!(!health.is_up());
    assert!(
        health.down_why().unwrap().contains("could not be made"),
        "{:?}",
        health.down_why()
    );
    let digest = digest_of(DATA, 1);
    assert_eq!(store.has(digest).await?, None);
    store
        .update_oneshot(digest, Bytes::from_static(DATA))
        .await?;
    std::fs::set_permissions(root.join("cas"), std::fs::Permissions::from_mode(0o755))?;
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(
        store.has(digest).await?,
        None,
        "absent at once while the probe makes it"
    );
    for _ in 0..200 {
        if health.is_up() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(health.is_up(), "{:?}", health.down_why());
    // Made as it is: the write skipped while it was down is not there.
    assert_eq!(store.has(digest).await?, None);
    store
        .update_oneshot(digest, Bytes::from_static(DATA))
        .await?;
    assert_eq!(store.has(digest).await?, Some(DATA.len() as u64));
    Ok(())
}

// A gRPC tier whose connection closes under a call (its port refusing, the
// connection given up) answers Cancelled. That is no answer: a probe that gets
// it keeps the tier down, and a call that gets it takes the tier down.
#[nativelink_test]
async fn a_cancelled_call_is_no_answer() -> Result<(), Error> {
    let backend = Switchable::new();
    backend.set(CANCELLED);
    let health = HealthStore::new(
        &HealthSpec {
            name: "box disk".to_string(),
            backend: StoreSpec::Memory(MemorySpec::default()),
            timeout_s: 5,
            recheck_s: 30,
            start_down: true,
        },
        Store::new(backend.clone()),
    );
    let store = Store::new(health.clone());
    let digest = digest_of(DATA, 1);
    // The first call sets off the probe; it gets Cancelled.
    assert_eq!(store.has(digest).await?, None);
    for _ in 0..100 {
        if backend.calls() > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(backend.calls(), 1, "the probe reached the tier");
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(!health.is_up(), "a Cancelled probe does not bring it back");

    // An up tier whose existence check is Cancelled is down, and the check
    // answers absent, not an error.
    let backend = Switchable::new();
    let (store, health) = health_over(&backend, 5, 30);
    backend.set(CANCELLED);
    assert_eq!(store.has(digest).await?, None);
    assert!(!health.is_up());
    assert!(
        health.down_why().unwrap().contains("canceled"),
        "{:?}",
        health.down_why()
    );
    Ok(())
}

fn hanging_tier_under_a_live_one(timeout_s: u64) -> (Arc<Switchable>, Arc<HealthStore>, Store) {
    let backend = Switchable::new();
    let (tier, health) = health_over(&backend, timeout_s, 30);
    let live = Store::new(MemoryStore::new(&MemorySpec::default()));
    let union = fast_slow(live, tier, StoreDirection::ReadOnly, true);
    (backend, health, union)
}

// A tier that is up but never answers, under a union whose callers each give
// up sooner than its timeout (Bazel's --remote_timeout is 60 s, the tier's
// timeout 120 s): every caller drops its call, and the timer with it. The
// first call given up leaves a probe no caller can drop, so the tier is down
// within its timeout and the union answers from the live tier at once.
#[nativelink_test]
async fn a_tier_whose_callers_all_give_up_first_is_down_within_its_timeout() -> Result<(), Error> {
    let (backend, health, union) = hanging_tier_under_a_live_one(1);
    backend.set(HANGING);
    let absent = digest_of(DATA, 7);
    let started = std::time::Instant::now();
    let given_up = tokio::time::timeout(Duration::from_millis(200), union.has(absent)).await;
    assert!(given_up.is_err(), "the existence check hangs on the tier");
    assert!(health.is_up(), "a call given up is no fault by itself");
    for _ in 0..300 {
        if !health.is_up() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert!(!health.is_up(), "the probe ends what the callers could not");
    assert!(
        started.elapsed() < Duration::from_secs(3),
        "{:?}",
        started.elapsed()
    );
    assert!(
        health.down_why().unwrap().contains("no answer"),
        "{:?}",
        health.down_why()
    );
    let asked = std::time::Instant::now();
    assert_eq!(union.has(absent).await?, None);
    assert!(
        asked.elapsed() < Duration::from_millis(200),
        "{:?}",
        asked.elapsed()
    );
    Ok(())
}

// A tier that answers after its caller gave up is not down: the probe the
// abandoned call leaves gets an answer.
#[nativelink_test]
async fn a_tier_that_answers_after_its_caller_gave_up_stays_up() -> Result<(), Error> {
    let backend = Switchable::new();
    let (store, health) = health_over(&backend, 2, 30);
    backend.set(SLOW);
    let digest = digest_of(DATA, 1);
    let given_up = tokio::time::timeout(Duration::from_millis(50), store.has(digest)).await;
    assert!(given_up.is_err());
    for _ in 0..100 {
        if backend.calls() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(backend.calls(), 2, "the call and its probe");
    tokio::time::sleep(SLOW_ANSWER * 2).await;
    assert!(health.is_up(), "{:?}", health.down_why());
    Ok(())
}
