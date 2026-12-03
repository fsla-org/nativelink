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

//! THE PRESENCE RULE of a `platform_router` (`ReachSpec`): before an action
//! goes to a child, every input sits in a store the child reads, else it is
//! copied there from a live copy; an input in no store that is up refuses it.

use core::pin::Pin;
use core::sync::atomic::{AtomicUsize, Ordering};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

mod utils {
    pub(crate) mod scheduler_utils;
}

use async_trait::async_trait;
use bytes::Bytes;
use nativelink_config::schedulers::{
    ChildReachSpec, PlacerSpec, PlatformRoute, PlatformRouteValue, PlatformRouterSpec, ReachSpec,
};
use nativelink_config::stores::{FastSlowSpec, HealthSpec, MemorySpec, StoreDirection, StoreSpec};
use nativelink_error::{Code, Error, ErrorContext, make_err};
use nativelink_macro::nativelink_test;
use nativelink_metric::{MetricsComponent, RootMetricsComponent};
use nativelink_proto::build::bazel::remote::execution::v2::{
    Command, Directory, DirectoryNode, FileNode,
};
use nativelink_scheduler::known_platform_property_provider::KnownPlatformPropertyProvider;
use nativelink_scheduler::platform_router_scheduler::PlatformRouterScheduler;
use nativelink_store::fast_slow_store::FastSlowStore;
use nativelink_store::health_store::HealthStore;
use nativelink_store::memory_store::MemoryStore;
use nativelink_store::store_manager::StoreManager;
use nativelink_util::action_messages::{ActionInfo, ActionStage, ActionState, OperationId};
use nativelink_util::background_spawn;
use nativelink_util::buf_channel::{DropCloserReadHalf, DropCloserWriteHalf};
use nativelink_util::common::DigestInfo;
use nativelink_util::health_utils::{HealthStatusIndicator, default_health_status_indicator};
use nativelink_util::operation_state_manager::{
    ActionStateResult, ActionStateResultStream, ClientStateManager, OperationFilter,
};
use nativelink_util::store_trait::{
    RemoveCallback, Store, StoreDriver, StoreKey, StoreLike, UploadSizeInfo,
};
use parking_lot::Mutex;
use pretty_assertions::assert_eq;
use prost::Message;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::watch;
use utils::scheduler_utils::{TokioWatchActionStateResult, make_base_action_info};

// A child that takes every action and counts them.
#[derive(MetricsComponent, Debug)]
struct Child {
    name: &'static str,
    added: Mutex<usize>,
    keep_alive: Mutex<Vec<watch::Sender<Arc<ActionState>>>>,
}

impl Child {
    fn new(name: &'static str) -> Arc<Self> {
        Arc::new(Self {
            name,
            added: Mutex::new(0),
            keep_alive: Mutex::new(Vec::new()),
        })
    }

    fn added(&self) -> usize {
        *self.added.lock()
    }
}

#[async_trait]
impl KnownPlatformPropertyProvider for Child {
    async fn get_known_properties(&self, _instance_name: &str) -> Result<Vec<String>, Error> {
        Ok(Vec::new())
    }
}

#[async_trait]
impl ClientStateManager for Child {
    async fn add_action(
        &self,
        client_operation_id: OperationId,
        action_info: Arc<ActionInfo>,
    ) -> Result<Box<dyn ActionStateResult>, Error> {
        *self.added.lock() += 1;
        let (tx, rx) = watch::channel(Arc::new(ActionState {
            client_operation_id: client_operation_id.clone(),
            stage: ActionStage::Queued,
            action_digest: action_info.unique_qualifier.digest(),
            last_transition_timestamp: SystemTime::now(),
        }));
        self.keep_alive.lock().push(tx);
        Ok(Box::new(TokioWatchActionStateResult::new(
            client_operation_id,
            action_info,
            rx,
        )))
    }

    async fn filter_operations<'a>(
        &'a self,
        _filter: OperationFilter,
    ) -> Result<ActionStateResultStream<'a>, Error> {
        Ok(Box::pin(futures::stream::empty()))
    }
}

impl RootMetricsComponent for Child {}

// A tier that cannot be reached: every call fails Unavailable.
#[derive(MetricsComponent)]
struct Unreachable {}

#[async_trait]
impl StoreDriver for Unreachable {
    async fn post_init(self: Arc<Self>) -> Result<(), Error> {
        Ok(())
    }

    async fn has_with_results(
        self: Pin<&Self>,
        _keys: &[StoreKey<'_>],
        _results: &mut [Option<u64>],
    ) -> Result<(), Error> {
        Err(make_err!(Code::Unavailable, "unreachable"))
    }

    async fn update(
        self: Pin<&Self>,
        _key: StoreKey<'_>,
        _reader: DropCloserReadHalf,
        _size_info: UploadSizeInfo,
    ) -> Result<u64, Error> {
        Err(make_err!(Code::Unavailable, "unreachable"))
    }

    async fn get_part(
        self: Pin<&Self>,
        _key: StoreKey<'_>,
        _writer: &mut DropCloserWriteHalf,
        _offset: u64,
        _length: Option<u64>,
    ) -> Result<(), Error> {
        Err(make_err!(Code::Unavailable, "unreachable"))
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

default_health_status_indicator!(Unreachable);

// A tier whose first `failures` writes end short (DATA_LOSS), then holds
// what it is given.
#[derive(MetricsComponent)]
struct Flaky {
    inner: Store,
    failures: Mutex<usize>,
}

impl Flaky {
    fn new(inner: Store, failures: usize) -> Arc<Self> {
        Arc::new(Self {
            inner,
            failures: Mutex::new(failures),
        })
    }
}

#[async_trait]
impl StoreDriver for Flaky {
    async fn post_init(self: Arc<Self>) -> Result<(), Error> {
        Ok(())
    }

    async fn has_with_results(
        self: Pin<&Self>,
        keys: &[StoreKey<'_>],
        results: &mut [Option<u64>],
    ) -> Result<(), Error> {
        self.inner.has_with_results(keys, results).await
    }

    async fn update(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        reader: DropCloserReadHalf,
        size_info: UploadSizeInfo,
    ) -> Result<u64, Error> {
        {
            let mut failures = self.failures.lock();
            if *failures > 0 {
                *failures -= 1;
                return Err(make_err!(
                    Code::DataLoss,
                    "Expected 437 upload bytes, received 443 : Slow store ended before the cache fill was complete"
                ));
            }
        }
        self.inner.update(key, reader, size_info).await
    }

    async fn get_part(
        self: Pin<&Self>,
        key: StoreKey<'_>,
        writer: &mut DropCloserWriteHalf,
        offset: u64,
        length: Option<u64>,
    ) -> Result<(), Error> {
        self.inner.get_part(key, writer, offset, length).await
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

default_health_status_indicator!(Flaky);

fn memory() -> Store {
    Store::new(MemoryStore::new(&MemorySpec::default()))
}

fn down_tier(name: &str) -> Store {
    Store::new(HealthStore::new(
        &HealthSpec {
            name: name.to_string(),
            backend: StoreSpec::Noop(nativelink_config::stores::NoopSpec::default()),
            timeout_s: 5,
            recheck_s: 300,
            start_down: false,
        },
        Store::new(Arc::new(Unreachable {})),
    ))
}

fn union(fast: &Store, slow: &Store) -> Store {
    Store::new(FastSlowStore::new_union(
        &FastSlowSpec {
            fast: StoreSpec::Memory(MemorySpec::default()),
            slow: StoreSpec::Memory(MemorySpec::default()),
            fast_direction: StoreDirection::ReadOnly,
            slow_direction: StoreDirection::ReadOnly,
            bypass_dedup_threshold_bytes: 0,
            has_slow_write_wait_timeout_s: 0,
            leader_inactivity_timeout_s: 0,
        },
        fast.clone(),
        slow.clone(),
    ))
}

// The desk's tier (`DESK`), BuildBuddy's (`BB`), a tier that is down
// (`DOWN`), and the source: every copy the router reaches.
struct Tiers {
    manager: StoreManager,
    desk: Store,
    bb: Store,
}

fn tiers(source_over_down: bool) -> Result<Tiers, Error> {
    let manager = StoreManager::new();
    let (desk, bb, down) = (memory(), memory(), down_tier("down"));
    manager.add_store("DESK", desk.clone())?;
    manager.add_store("BB", bb.clone())?;
    manager.add_store("DOWN", down.clone())?;
    let source = union(&desk, &bb);
    manager.add_store(
        "SOURCE",
        if source_over_down {
            union(&source, &down)
        } else {
            source
        },
    )?;
    Ok(Tiers { manager, desk, bb })
}

const fn digest(seed: u8, len: usize) -> DigestInfo {
    DigestInfo::new([seed; 32], len as u64)
}

async fn put(store: &Store, digest: DigestInfo, data: Bytes) -> Result<(), Error> {
    store.update_oneshot(digest, data).await
}

async fn put_blob(store: &Store, seed: u8, len: usize) -> Result<DigestInfo, Error> {
    let digest = digest(seed, len);
    put(store, digest, Bytes::from(vec![seed; len])).await?;
    Ok(digest)
}

async fn put_directory(
    store: &Store,
    seed: u8,
    files: &[DigestInfo],
    directories: &[DigestInfo],
) -> Result<DigestInfo, Error> {
    let directory = Directory {
        files: files
            .iter()
            .enumerate()
            .map(|(i, d)| FileNode {
                name: format!("file_{i}"),
                digest: Some((*d).into()),
                is_executable: false,
                node_properties: None,
            })
            .collect(),
        directories: directories
            .iter()
            .enumerate()
            .map(|(i, d)| DirectoryNode {
                name: format!("dir_{i}"),
                digest: Some((*d).into()),
            })
            .collect(),
        ..Directory::default()
    };
    let bytes = Bytes::from(directory.encode_to_vec());
    let digest = digest(seed, bytes.len());
    put(store, digest, bytes).await?;
    Ok(digest)
}

// An action whose Action and Command blobs are on the desk (Bazel uploaded
// them there), its input root `root`.
async fn action(
    desk: &Store,
    seed: u8,
    root: DigestInfo,
    gpu: bool,
) -> Result<Arc<ActionInfo>, Error> {
    let action_digest = put_blob(desk, seed, 40).await?;
    let mut info = make_base_action_info(UNIX_EPOCH, action_digest)
        .as_ref()
        .clone();
    info.command_digest = put_blob(desk, seed + 1, 60).await?;
    info.input_root_digest = root;
    if gpu {
        info.platform_properties
            .insert("gpu_arch".to_string(), "sm_90a".to_string());
    }
    Ok(Arc::new(info))
}

fn child(name: &str, reads: &[&str], copy_to: &[&str]) -> (String, ChildReachSpec) {
    (
        name.to_string(),
        ChildReachSpec {
            reads: reads.iter().map(ToString::to_string).collect(),
            copy_to: copy_to.iter().map(ToString::to_string).collect(),
        },
    )
}

// BuildBuddy (`CLOUD`, the default) reads BuildBuddy alone; the box (`BOX`)
// reads the desk's tier and BuildBuddy.
fn spec(children: Vec<(String, ChildReachSpec)>, verified_ttl_s: u64) -> PlatformRouterSpec {
    PlatformRouterSpec {
        routes: vec![PlatformRoute {
            platform_properties: HashMap::from([(
                "gpu_arch".to_string(),
                PlatformRouteValue::One("sm_90a".to_string()),
            )]),
            scheduler: "BOX".to_string(),
            place: Vec::new(),
        }],
        default_scheduler: Some("CLOUD".to_string()),
        max_tracked_operations: 100,
        child_timeout_s: 0,
        placer: None,
        reach: Some(ReachSpec {
            source: "SOURCE".to_string(),
            children: children.into_iter().collect(),
            verified_ttl_s,
        }),
    }
}

fn standard() -> Vec<(String, ChildReachSpec)> {
    vec![
        child("CLOUD", &["BB"], &["BB"]),
        child("BOX", &["DESK", "BB"], &["DESK"]),
    ]
}

fn make_router(
    spec: &PlatformRouterSpec,
    manager: &StoreManager,
    cloud: &Arc<Child>,
    boxed: &Arc<Child>,
) -> Result<PlatformRouterScheduler, Error> {
    let children: HashMap<String, Arc<dyn KnownPlatformPropertyProvider>> = [cloud, boxed]
        .iter()
        .map(|c| {
            let scheduler: Arc<dyn KnownPlatformPropertyProvider> = (*c).clone();
            (c.name.to_string(), scheduler)
        })
        .collect();
    PlatformRouterScheduler::new_with_stores(spec, &children, Some(manager))
}

async fn held(store: &Store, digests: &[DigestInfo]) -> Result<Vec<bool>, Error> {
    let mut out = Vec::new();
    for d in digests {
        out.push(store.has(*d).await?.is_some());
    }
    Ok(out)
}

// T101's direction (b): a box's output -- on the desk's tier alone, never
// written through -- read by a BuildBuddy action: the router copies to
// BuildBuddy exactly the action's inputs BuildBuddy lacks, then hands it on.
#[nativelink_test]
async fn a_buildbuddy_action_gets_its_inputs_copied_into_buildbuddy() -> Result<(), Error> {
    let t = tiers(false)?;
    let box_output = put_blob(&t.desk, 10, 3000).await?;
    let in_bb = put_blob(&t.bb, 11, 500).await?;
    let elsewhere = put_blob(&t.desk, 12, 7).await?;
    let sub = put_directory(&t.desk, 20, &[in_bb], &[]).await?;
    let root = put_directory(&t.desk, 21, &[box_output], &[sub]).await?;
    let info = action(&t.desk, 30, root, false).await?;
    let (cloud, boxed) = (Child::new("CLOUD"), Child::new("BOX"));
    let router = make_router(&spec(standard(), 300), &t.manager, &cloud, &boxed)?;
    router
        .add_action(OperationId::default(), info.clone())
        .await?;
    assert_eq!(cloud.added(), 1);
    let wanted = [
        box_output,
        sub,
        root,
        info.digest(),
        info.command_digest,
        in_bb,
    ];
    assert_eq!(held(&t.bb, &wanted).await?, vec![true; 6]);
    // Only the action's inputs: a desk blob it does not read stays there.
    assert_eq!(held(&t.bb, &[elsewhere]).await?, vec![false]);
    Ok(())
}

// T101's direction (a): a blob only BuildBuddy holds read by a box that
// reads BuildBuddy itself is present to it: nothing is copied.
#[nativelink_test]
async fn a_box_that_reads_buildbuddy_needs_no_copy() -> Result<(), Error> {
    let t = tiers(false)?;
    let bb_output = put_blob(&t.bb, 10, 3000).await?;
    let root = put_directory(&t.bb, 21, &[bb_output], &[]).await?;
    let info = action(&t.desk, 30, root, true).await?;
    let (cloud, boxed) = (Child::new("CLOUD"), Child::new("BOX"));
    let router = make_router(&spec(standard(), 300), &t.manager, &cloud, &boxed)?;
    router.add_action(OperationId::default(), info).await?;
    assert_eq!(boxed.added(), 1);
    assert_eq!(held(&t.desk, &[bb_output, root]).await?, vec![false, false]);
    Ok(())
}

// An input no store holds refuses the action, naming it; the child is
// never handed it.
#[nativelink_test]
async fn an_input_in_no_store_refuses_the_action() -> Result<(), Error> {
    let t = tiers(false)?;
    let lost = digest(99, 1234);
    let root = put_directory(&t.desk, 21, &[lost], &[]).await?;
    let info = action(&t.desk, 30, root, false).await?;
    let (cloud, boxed) = (Child::new("CLOUD"), Child::new("BOX"));
    let router = make_router(&spec(standard(), 300), &t.manager, &cloud, &boxed)?;
    let error = router
        .add_action(OperationId::default(), info)
        .await
        .err()
        .expect("refused");
    assert_eq!(error.code, Code::FailedPrecondition, "{error:?}");
    assert!(
        error.message_string().contains(&lost.to_string()),
        "{error:?}"
    );
    assert_eq!(cloud.added(), 0);
    // T380: the client is told each missing input as a `MISSING` violation
    // (the context the execution server turns into the PreconditionFailure
    // Bazel uploads from), the hash and size of the digest.
    assert_eq!(
        error.context,
        ErrorContext::MissingDigests {
            digests: vec![(lost.packed_hash().to_string(), 1234)],
            digest_function: None,
        },
        "{error:?}"
    );
    Ok(())
}

// A copy that ends short is made again (T380: "Slow store ended before the
// cache fill was complete"): the input lands in the child's tier.
#[nativelink_test]
async fn a_copy_that_ended_short_is_made_again() -> Result<(), Error> {
    let manager = StoreManager::new();
    let (desk, bb) = (memory(), memory());
    let flaky = Store::new(Flaky::new(bb.clone(), 2));
    manager.add_store("DESK", desk.clone())?;
    manager.add_store("BB", flaky)?;
    manager.add_store("DOWN", down_tier("down"))?;
    manager.add_store("SOURCE", union(&desk, &bb))?;
    let wanted = put_blob(&desk, 10, 3000).await?;
    let root = put_directory(&desk, 21, &[wanted], &[]).await?;
    let info = action(&desk, 30, root, false).await?;
    let (cloud, boxed) = (Child::new("CLOUD"), Child::new("BOX"));
    let router = make_router(&spec(standard(), 300), &manager, &cloud, &boxed)?;
    router.add_action(OperationId::default(), info).await?;
    assert_eq!(cloud.added(), 1);
    assert_eq!(held(&bb, &[wanted]).await?, vec![true]);
    Ok(())
}

// A tier that is down is absent: an input that was reachable only through
// it is copied from a live copy into the next tier the child reads that is
// up; with no live copy it is a miss.
#[nativelink_test]
async fn a_down_tier_is_absent_and_a_live_copy_is_copied_past_it() -> Result<(), Error> {
    let t = tiers(true)?;
    // The child reads the down tier first, then the desk's; the input's live
    // copy is on BuildBuddy, which the child does not read.
    let input = put_blob(&t.bb, 10, 3000).await?;
    let root = put_directory(&t.desk, 21, &[input], &[]).await?;
    let info = action(&t.desk, 30, root, true).await?;
    let children = vec![
        child("CLOUD", &["BB"], &["BB"]),
        child("BOX", &["DOWN", "DESK"], &["DOWN", "DESK"]),
    ];
    let (cloud, boxed) = (Child::new("CLOUD"), Child::new("BOX"));
    let router = make_router(&spec(children, 300), &t.manager, &cloud, &boxed)?;
    router.add_action(OperationId::default(), info).await?;
    assert_eq!(boxed.added(), 1);
    assert_eq!(held(&t.desk, &[input]).await?, vec![true]);
    // BuildBuddy down too: the input's only copy is unreachable, a miss.
    let t = tiers(true)?;
    let manager = StoreManager::new();
    manager.add_store("DESK", t.desk.clone())?;
    manager.add_store("DOWN", down_tier("buildbuddy"))?;
    manager.add_store("BB", down_tier("buildbuddy"))?;
    manager.add_store("SOURCE", union(&t.desk, &down_tier("buildbuddy")))?;
    let lost = digest(10, 3000);
    let root = put_directory(&t.desk, 22, &[lost], &[]).await?;
    let info = action(&t.desk, 40, root, false).await?;
    let (cloud, boxed) = (Child::new("CLOUD"), Child::new("BOX"));
    let second = make_router(&spec(standard(), 300), &manager, &cloud, &boxed)?;
    let error = second
        .add_action(OperationId::default(), info)
        .await
        .err()
        .expect("refused");
    assert_eq!(error.code, Code::FailedPrecondition, "{error:?}");
    assert_eq!(cloud.added(), 0);
    Ok(())
}

// A copy goes into the first `copy_to` store that is up; with none up the
// action is refused Unavailable, never handed on to fail there.
#[nativelink_test]
async fn with_no_store_up_to_copy_into_the_action_is_refused() -> Result<(), Error> {
    let t = tiers(false)?;
    let input = put_blob(&t.desk, 10, 3000).await?;
    let root = put_directory(&t.desk, 21, &[input], &[]).await?;
    let info = action(&t.desk, 30, root, false).await?;
    let children = vec![
        child("CLOUD", &["DOWN"], &["DOWN"]),
        child("BOX", &["DESK"], &["DESK"]),
    ];
    let (cloud, boxed) = (Child::new("CLOUD"), Child::new("BOX"));
    let router = make_router(&spec(children, 300), &t.manager, &cloud, &boxed)?;
    let error = router
        .add_action(OperationId::default(), info)
        .await
        .err()
        .expect("refused");
    assert_eq!(error.code, Code::Unavailable, "{error:?}");
    assert!(
        error.message_string().contains("no store took"),
        "{error:?}"
    );
    assert_eq!(cloud.added(), 0);
    Ok(())
}

// A directory whose tree was found in a child's reach is taken as there for
// `verified_ttl_s`: an action sharing it is not checked under it again
// (zero: every action checks its whole tree).
#[nativelink_test]
async fn a_verified_tree_is_not_checked_again_within_its_ttl() -> Result<(), Error> {
    for (ttl, recopied) in [(300, false), (0, true)] {
        let t = tiers(false)?;
        let input = put_blob(&t.desk, 10, 3000).await?;
        let root = put_directory(&t.desk, 21, &[input], &[]).await?;
        let (cloud, boxed) = (Child::new("CLOUD"), Child::new("BOX"));
        let router = make_router(&spec(standard(), ttl), &t.manager, &cloud, &boxed)?;
        let first = action(&t.desk, 30, root, false).await?;
        router.add_action(OperationId::default(), first).await?;
        assert_eq!(held(&t.bb, &[input]).await?, vec![true]);
        t.bb.as_store_driver_pin().remove(input.into()).await?;
        let second = action(&t.desk, 40, root, false).await?;
        router.add_action(OperationId::default(), second).await?;
        assert_eq!(held(&t.bb, &[input]).await?, vec![recopied], "ttl {ttl}");
    }
    Ok(())
}

// A spec that names a store or a child the router does not have is refused.
#[nativelink_test]
async fn a_reach_naming_what_is_not_there_is_refused() -> Result<(), Error> {
    let t = tiers(false)?;
    let (cloud, boxed) = (Child::new("CLOUD"), Child::new("BOX"));
    for (children, words) in [
        (vec![child("CLOUD", &["NOPE"], &[])], "store 'NOPE'"),
        (vec![child("MODAL", &["BB"], &[])], "scheduler 'MODAL'"),
        (vec![child("CLOUD", &["BB"], &["DESK"])], "does not read"),
    ] {
        let error = make_router(&spec(children, 300), &t.manager, &cloud, &boxed).unwrap_err();
        assert!(error.message_string().contains(words), "{error:?}");
    }
    let error = PlatformRouterScheduler::new(
        &spec(standard(), 300),
        &HashMap::<String, Arc<dyn KnownPlatformPropertyProvider>>::new(),
    )
    .unwrap_err();
    assert!(
        error.message_string().contains("needs the server's stores")
            || error.message_string().contains("names scheduler"),
        "{error:?}"
    );
    Ok(())
}

// -- the survey: the placer's data-movement term ---------------------------------------------------------------------

/// A placer on a Unix socket choosing `choose` for every placement and
/// keeping each request it was sent.
struct FakePlacer {
    socket: String,
    requests: Arc<Mutex<Vec<Value>>>,
}

impl FakePlacer {
    fn start(choose: &'static str) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let socket = std::env::temp_dir().join(format!(
            "nl-reach-placer-{}-{}.sock",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        drop(std::fs::remove_file(&socket));
        let listener = tokio::net::UnixListener::bind(&socket).unwrap();
        let requests: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let kept = requests.clone();
        background_spawn!("reach_placer", async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let (read, mut write) = stream.into_split();
                let mut line = String::new();
                BufReader::new(read).read_line(&mut line).await.unwrap();
                let request: Value = serde_json::from_str(&line).unwrap();
                let answer = if request["op"] == "place" {
                    json!({"scheduler": choose})
                } else {
                    json!({})
                };
                kept.lock().push(request);
                let mut reply = serde_json::to_vec(&answer).unwrap();
                reply.push(b'\n');
                write.write_all(&reply).await.unwrap();
            }
        });
        Self {
            socket: socket.to_string_lossy().into_owned(),
            requests,
        }
    }

    fn places(&self) -> Vec<Value> {
        self.requests
            .lock()
            .iter()
            .filter(|r| r["op"] == "place")
            .cloned()
            .collect()
    }
}

// THE CPU ROUTE placed among BuildBuddy (`CLOUD`, reading BuildBuddy alone)
// and a box (`BOX`, reading the desk's tier and BuildBuddy).
fn placed(placer: &FakePlacer) -> PlatformRouterSpec {
    let mut spec = spec(standard(), 300);
    spec.routes = vec![PlatformRoute {
        platform_properties: HashMap::new(),
        scheduler: String::new(),
        place: vec!["CLOUD".to_string(), "BOX".to_string()],
    }];
    spec.placer = Some(PlacerSpec {
        socket: placer.socket.clone(),
        timeout_s: 5,
        max_retries: 0,
        check_interval_s: 60,
        headers: Vec::new(),
    });
    spec
}

// The placer is told, for each candidate, what its reads lack of the
// action's inputs (the copy the presence rule would make before it goes
// there): BuildBuddy lacks the desk's blob, the action, its command and
// their directories; the box lacks nothing. The chosen child's presence rule
// runs on that survey: chosen, the box gets no copy into BuildBuddy.
#[nativelink_test]
async fn the_placer_hears_what_each_candidate_lacks_and_the_choice_copies_only_its_own()
-> Result<(), Error> {
    for (choose, copied) in [("BOX", false), ("CLOUD", true)] {
        let t = tiers(false)?;
        let on_desk = put_blob(&t.desk, 10, 3000).await?;
        let in_bb = put_blob(&t.bb, 11, 500).await?;
        let sub = put_directory(&t.bb, 20, &[in_bb], &[]).await?;
        let root = put_directory(&t.desk, 21, &[on_desk], &[sub]).await?;
        let info = action(&t.desk, 30, root, false).await?;
        let placer = FakePlacer::start(choose);
        let (cloud, boxed) = (Child::new("CLOUD"), Child::new("BOX"));
        let router = make_router(&placed(&placer), &t.manager, &cloud, &boxed)?;
        router
            .add_action(OperationId::default(), info.clone())
            .await?;
        let place = &placer.places()[0];
        let lacking = 3000 + 40 + 60 + root.size_bytes();
        assert_eq!(
            place["absent"]["CLOUD"],
            json!({"blobs": 4, "bytes": lacking, "reads_up": true, "copy_to_up": true}),
            "{place}"
        );
        assert_eq!(
            place["absent"]["BOX"],
            json!({"blobs": 0, "bytes": 0, "reads_up": true, "copy_to_up": true})
        );
        // The command blob here is no Command: no program.
        assert_eq!(place["program"], Value::Null);
        assert_eq!(
            (cloud.added(), boxed.added()),
            (usize::from(copied), usize::from(!copied))
        );
        assert_eq!(
            held(&t.bb, &[on_desk, root, info.digest(), info.command_digest]).await?,
            vec![copied; 4],
            "chose {choose}"
        );
    }
    Ok(())
}

// A candidate whose every read is down is told so (`reads_up` false), with
// every input absent; the program the step runs comes from its Command.
#[nativelink_test]
async fn a_candidate_reading_only_a_down_tier_is_told_so_and_the_program_is_named()
-> Result<(), Error> {
    let t = tiers(true)?;
    let input = put_blob(&t.desk, 10, 3000).await?;
    let root = put_directory(&t.desk, 21, &[input], &[]).await?;
    let mut info = action(&t.desk, 30, root, false).await?.as_ref().clone();
    let command = Command {
        arguments: vec![
            "external/bazel_tools/tools/test/generate-xml.sh".to_string(),
            "test.log".to_string(),
        ],
        ..Command::default()
    };
    let bytes = Bytes::from(command.encode_to_vec());
    info.command_digest = digest(77, bytes.len());
    put(&t.desk, info.command_digest, bytes).await?;
    let placer = FakePlacer::start("BOX");
    let mut spec = placed(&placer);
    spec.reach.as_mut().unwrap().children = vec![
        child("CLOUD", &["DOWN"], &["DOWN"]),
        child("BOX", &["DESK", "BB"], &["DESK"]),
    ]
    .into_iter()
    .collect();
    let (cloud, boxed) = (Child::new("CLOUD"), Child::new("BOX"));
    let router = make_router(&spec, &t.manager, &cloud, &boxed)?;
    router
        .add_action(OperationId::default(), Arc::new(info))
        .await?;
    let place = &placer.places()[0];
    assert_eq!(place["absent"]["CLOUD"]["reads_up"], json!(false));
    assert_eq!(place["absent"]["CLOUD"]["copy_to_up"], json!(false));
    assert_eq!(place["absent"]["CLOUD"]["blobs"], json!(4));
    assert_eq!(place["absent"]["BOX"]["blobs"], json!(0));
    assert_eq!(
        place["program"],
        json!("external/bazel_tools/tools/test/generate-xml.sh")
    );
    assert_eq!(boxed.added(), 1);
    Ok(())
}
