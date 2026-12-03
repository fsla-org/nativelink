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

//! THE PRESENCE RULE of a `platform_router` (`ReachSpec`): every input of an
//! action sits in a store the child it goes to reads, else the router copies
//! it there before handing the action on.

use core::num::NonZeroUsize;
use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::time::Instant;

use futures::stream::{self, StreamExt};
use lru::LruCache;
use nativelink_config::schedulers::ReachSpec;
use nativelink_error::{Code, Error, ErrorContext, ResultExt, make_err, make_input_err};
use nativelink_metric::MetricsComponent;
use nativelink_proto::build::bazel::remote::execution::v2::{Command, Directory};
use nativelink_store::ac_utils::get_and_decode_digest;
use nativelink_store::health_store::HealthStore;
use nativelink_store::store_manager::StoreManager;
use nativelink_util::action_messages::ActionInfo;
use nativelink_util::buf_channel::make_buf_channel_pair;
use nativelink_util::common::DigestInfo;
use nativelink_util::store_trait::{Store, StoreKey, StoreLike, UploadSizeInfo};
use parking_lot::Mutex;
use tracing::{info, warn};

/// Directories fetched at once while reading an input tree.
const TREE_CONCURRENCY: usize = 32;
/// Blobs copied at once.
const COPY_CONCURRENCY: usize = 8;
/// Directories remembered as verified in a child's reach.
const VERIFIED_CAPACITY: usize = 100_000;
/// Missing inputs named in a refusal.
const NAMED_MISSES: usize = 5;
/// A copy that ended short or on a transient failure (a store's fill that
/// ended before it was complete, `DATA_LOSS`) is made again from the start
/// this many times in all, after `COPY_RETRY_PAUSE` doubled each time.
const COPY_ATTEMPTS: u32 = 3;
const COPY_RETRY_PAUSE: Duration = Duration::from_millis(200);
/// Copied blobs named in the log line of one action (more are counted only).
const NAMED_COPIES: usize = 20;

/// Where one copy went and its bytes, or why none took it.
type Copied = Result<(String, u64), Error>;

/// A store by its name in the config.
#[derive(Clone)]
struct Named {
    name: String,
    store: Store,
}

impl Named {
    /// Up, unless it is a `health` store that is down.
    fn is_up(&self) -> bool {
        self.store
            .inner_store(None::<StoreKey>)
            .as_any()
            .downcast_ref::<HealthStore>()
            .is_none_or(HealthStore::is_up)
    }
}

struct ChildReach {
    reads: Vec<Named>,
    copy_to: Vec<Named>,
}

/// What the presence rule did for one action.
#[derive(Debug, Default, PartialEq, Eq)]
pub(crate) struct ReachReport {
    /// The action's inputs checked (blobs, the Action and Command included,
    /// those under directories verified recently not counted).
    pub(crate) inputs: usize,
    /// Those the child's reads held none of.
    pub(crate) absent: usize,
    /// Those copied, their bytes, and the stores they went into.
    pub(crate) copied: usize,
    pub(crate) copied_bytes: u64,
    pub(crate) into: BTreeSet<String>,
    /// The blobs copied, the first `NAMED_COPIES` of them.
    pub(crate) named: Vec<String>,
}

/// What one child of a survey lacks: its absent inputs (indexes into the
/// survey's keys), and whether a store it reads, or one a copy may go
/// into, is up.
#[derive(Debug, Default)]
pub(crate) struct ChildAbsent {
    absent: Vec<usize>,
    pub(crate) bytes: u64,
    pub(crate) reads_up: bool,
    pub(crate) copy_to_up: bool,
}

impl ChildAbsent {
    /// Its absent inputs, counted.
    pub(crate) const fn blobs(&self) -> usize {
        self.absent.len()
    }
}

/// THE SURVEY of one action before it is placed: its inputs read once, and
/// for each candidate child the presence rule covers, what it lacks -- the
/// placer's data-movement term, and the chosen child's presence rule
/// without a second walk.
#[derive(Debug, Default)]
pub(crate) struct Survey {
    keys: Vec<DigestInfo>,
    walked: Vec<DigestInfo>,
    unreadable: Vec<DigestInfo>,
    pub(crate) children: HashMap<usize, ChildAbsent>,
    /// The Command's first argument (the program the step runs), where the
    /// Command reads.
    pub(crate) program: Option<String>,
}

#[derive(MetricsComponent)]
pub(crate) struct Reach {
    source: Named,
    children: HashMap<usize, ChildReach>,
    verified_ttl: Option<Duration>,
    /// A directory whose whole tree was in a child's reach, by (child, digest),
    /// and when.
    verified: Mutex<LruCache<(usize, DigestInfo), Instant>>,
    #[metric(help = "Actions whose inputs the presence rule checked.")]
    checked_actions: AtomicU64,
    #[metric(help = "Inputs copied into a child's reach.")]
    copied_blobs: AtomicU64,
    #[metric(help = "Bytes copied into a child's reach.")]
    copied_bytes: AtomicU64,
    #[metric(help = "Actions refused: an input was in no store that is up.")]
    refused_actions: AtomicU64,
}

impl core::fmt::Debug for Reach {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("Reach")
            .field("source", &self.source.name)
            .field(
                "children",
                &self
                    .children
                    .iter()
                    .map(|(child, reach)| {
                        (
                            *child,
                            reach
                                .reads
                                .iter()
                                .map(|n| n.name.clone())
                                .collect::<Vec<_>>(),
                            reach
                                .copy_to
                                .iter()
                                .map(|n| n.name.clone())
                                .collect::<Vec<_>>(),
                        )
                    })
                    .collect::<Vec<_>>(),
            )
            .finish_non_exhaustive()
    }
}

fn named(store_manager: &StoreManager, name: &str, what: &str) -> Result<Named, Error> {
    let store = store_manager.get_store(name).ok_or_else(|| {
        make_input_err!(
            "platform_router reach: {what} names store '{name}', which is not in the top-level `stores` list"
        )
    })?;
    Ok(Named {
        name: name.to_string(),
        store,
    })
}

impl Reach {
    /// The reach of the children `child_of` names, its stores from
    /// `store_manager`.
    pub(crate) fn new(
        spec: &ReachSpec,
        child_of: impl Fn(&str) -> Option<usize>,
        store_manager: &StoreManager,
    ) -> Result<Self, Error> {
        let source = named(store_manager, &spec.source, "source")?;
        let mut children = HashMap::new();
        for (child_name, child) in &spec.children {
            let index = child_of(child_name).ok_or_else(|| {
                make_input_err!(
                    "platform_router reach names scheduler '{child_name}', which is none of the router's children"
                )
            })?;
            let what = format!("child '{child_name}'");
            let reads = child
                .reads
                .iter()
                .map(|name| named(store_manager, name, &what))
                .collect::<Result<Vec<_>, _>>()?;
            if reads.is_empty() {
                return Err(make_input_err!(
                    "platform_router reach: {what} reads no store"
                ));
            }
            let copy_to = child
                .copy_to
                .iter()
                .map(|name| {
                    if child.reads.contains(name) {
                        named(store_manager, name, &what)
                    } else {
                        Err(make_input_err!(
                            "platform_router reach: {what} copies into '{name}', which it does not read"
                        ))
                    }
                })
                .collect::<Result<Vec<_>, _>>()?;
            children.insert(index, ChildReach { reads, copy_to });
        }
        Ok(Self {
            source,
            children,
            verified_ttl: (spec.verified_ttl_s != 0)
                .then(|| Duration::from_secs(spec.verified_ttl_s)),
            verified: Mutex::new(LruCache::new(
                NonZeroUsize::new(VERIFIED_CAPACITY).expect("a positive capacity"),
            )),
            checked_actions: AtomicU64::new(0),
            copied_blobs: AtomicU64::new(0),
            copied_bytes: AtomicU64::new(0),
            refused_actions: AtomicU64::new(0),
        })
    }

    /// Whether the presence rule applies to `child`.
    pub(crate) fn covers(&self, child: usize) -> bool {
        self.children.contains_key(&child)
    }

    fn is_verified(&self, child: usize, digest: &DigestInfo, now: Instant) -> bool {
        let Some(ttl) = self.verified_ttl else {
            return false;
        };
        self.verified
            .lock()
            .get(&(child, *digest))
            .is_some_and(|at| now.duration_since(*at) < ttl)
    }

    /// The action's inputs, but those under a directory verified recently in
    /// the reach of every one of `children`: the blobs (sizes above zero: the
    /// empty blob is always present), the directories read, and the
    /// directories no store holds.
    async fn inputs(
        &self,
        children: &[usize],
        action_info: &ActionInfo,
    ) -> Result<(Vec<DigestInfo>, Vec<DigestInfo>, Vec<DigestInfo>), Error> {
        let now = Instant::now();
        let mut blobs: HashSet<DigestInfo> = HashSet::new();
        blobs.insert(action_info.digest());
        blobs.insert(action_info.command_digest);
        let mut walked = Vec::new();
        let mut unreadable = Vec::new();
        let mut seen: HashSet<DigestInfo> = HashSet::new();
        let mut frontier = vec![action_info.input_root_digest];
        while !frontier.is_empty() {
            let todo: Vec<DigestInfo> = frontier
                .drain(..)
                .filter(|digest| {
                    seen.insert(*digest)
                        && !children
                            .iter()
                            .all(|child| self.is_verified(*child, digest, now))
                })
                .collect();
            let source = &self.source.store;
            let fetched: Vec<(DigestInfo, Result<Directory, Error>)> = stream::iter(todo)
                .map(|digest| async move {
                    (
                        digest,
                        get_and_decode_digest::<Directory>(source, digest.into()).await,
                    )
                })
                .buffer_unordered(TREE_CONCURRENCY)
                .collect()
                .await;
            for (digest, directory) in fetched {
                blobs.insert(digest);
                let directory = match directory {
                    Ok(directory) => directory,
                    Err(error) if error.code == Code::NotFound => {
                        unreadable.push(digest);
                        continue;
                    }
                    Err(error) => {
                        return Err(error.append(format!(
                            "platform_router reach: reading directory {digest} of the input tree"
                        )));
                    }
                };
                walked.push(digest);
                for file in &directory.files {
                    let digest = file
                        .digest
                        .as_ref()
                        .err_tip(|| "a file node of the input tree has no digest")?;
                    blobs.insert(DigestInfo::try_from(digest)?);
                }
                for sub in &directory.directories {
                    let digest = sub
                        .digest
                        .as_ref()
                        .err_tip(|| "a directory node of the input tree has no digest")?;
                    frontier.push(DigestInfo::try_from(digest)?);
                }
            }
        }
        blobs.retain(|digest| digest.size_bytes() > 0);
        Ok((blobs.into_iter().collect(), walked, unreadable))
    }

    /// The indexes of `keys` none of `stores` holds (a store that fails is
    /// taken to hold none of them).
    async fn absent_from(keys: &[DigestInfo], stores: &[Named]) -> Vec<usize> {
        let mut absent: Vec<usize> = (0..keys.len()).collect();
        for named in stores {
            if absent.is_empty() {
                break;
            }
            let asked: Vec<StoreKey<'_>> = absent.iter().map(|&i| keys[i].into()).collect();
            let mut found = vec![None; asked.len()];
            match named.store.has_with_results(&asked, &mut found).await {
                Ok(()) => {
                    absent = absent
                        .into_iter()
                        .zip(found)
                        .filter_map(|(i, size)| size.is_none().then_some(i))
                        .collect();
                }
                Err(error) => warn!(
                    store = named.name,
                    ?error,
                    "platform_router reach: an existence check failed; its store counts as holding none"
                ),
            }
        }
        absent
    }

    /// One blob from the source into `target`, then checked there.
    async fn copy(&self, digest: DigestInfo, target: &Named) -> Result<u64, Error> {
        let (mut tx, rx) = make_buf_channel_pair();
        let source = self.source.store.clone();
        let read = async move { source.get_part(digest, &mut tx, 0, None).await };
        let write = target
            .store
            .update(digest, rx, UploadSizeInfo::ExactSize(digest.size_bytes()));
        let (read, write) = tokio::join!(read, write);
        read.err_tip(|| format!("reading {digest} from '{}'", self.source.name))?;
        write.err_tip(|| format!("writing {digest} into '{}'", target.name))?;
        if target.store.has(digest).await?.is_none() {
            return Err(make_err!(
                Code::Unavailable,
                "'{}' does not hold {digest} after the copy (it went down)",
                target.name
            ));
        }
        Ok(digest.size_bytes())
    }

    /// `copy`, made again from the start where it ended short or on a
    /// failure that may pass (T380: "Expected 437 upload bytes, received 443:
    /// Slow store ended before the cache fill was complete", a blip of the
    /// slow tier), up to `COPY_ATTEMPTS` times; a blob that is not there or a
    /// request that is wrong is not made again.
    async fn copy_retrying(&self, digest: DigestInfo, target: &Named) -> Result<u64, Error> {
        let mut pause = COPY_RETRY_PAUSE;
        let mut attempt = 1;
        loop {
            match self.copy(digest, target).await {
                Ok(bytes) => return Ok(bytes),
                Err(error) if attempt < COPY_ATTEMPTS && Self::copy_may_pass(&error) => {
                    warn!(
                        %digest,
                        store = target.name,
                        attempt,
                        ?error,
                        "platform_router reach: a copy failed; made again"
                    );
                    tokio::time::sleep(pause).await;
                    pause *= 2;
                    attempt += 1;
                }
                Err(error) => return Err(error),
            }
        }
    }

    /// Whether a failed copy may succeed made again.
    const fn copy_may_pass(error: &Error) -> bool {
        matches!(
            error.code,
            Code::DataLoss
                | Code::Internal
                | Code::Unavailable
                | Code::DeadlineExceeded
                | Code::Aborted
                | Code::Unknown
                | Code::ResourceExhausted
        )
    }

    /// One blob into the first store of `copy_to` that is up and takes it.
    async fn copy_in(&self, digest: DigestInfo, copy_to: &[Named]) -> Result<(String, u64), Error> {
        let mut why = Vec::new();
        for target in copy_to {
            if !target.is_up() {
                why.push(format!("'{}' is down", target.name));
                continue;
            }
            match self.copy_retrying(digest, target).await {
                Ok(bytes) => return Ok((target.name.clone(), bytes)),
                Err(error) => why.push(error.message_string()),
            }
        }
        Err(make_err!(
            Code::Unavailable,
            "no store took {digest}: {}",
            why.join("; ")
        ))
    }

    /// THE SURVEY of an action for the placer: its inputs read once, then
    /// each store any of `candidates` reads asked once, nearest first, for
    /// the inputs some child reading it still lacks; per child, what none of
    /// its reads holds. A child whose reads hold every input has the walked
    /// directories counted as verified in its reach.
    pub(crate) async fn survey(
        &self,
        candidates: &[usize],
        action_info: &ActionInfo,
    ) -> Result<Survey, Error> {
        let covered: Vec<usize> = candidates
            .iter()
            .copied()
            .filter(|child| self.children.contains_key(child))
            .collect();
        let program =
            get_and_decode_digest::<Command>(&self.source.store, action_info.command_digest.into())
                .await
                .ok()
                .and_then(|command| command.arguments.into_iter().next());
        if covered.is_empty() {
            return Ok(Survey {
                program,
                ..Survey::default()
            });
        }
        let (keys, walked, unreadable) = self.inputs(&covered, action_info).await?;
        let mut absent: HashMap<usize, Vec<bool>> = covered
            .iter()
            .map(|child| (*child, vec![true; keys.len()]))
            .collect();
        let mut stores: Vec<&Named> = Vec::new();
        for child in &covered {
            for named in &self.children[child].reads {
                if !stores.iter().any(|known| known.name == named.name) {
                    stores.push(named);
                }
            }
        }
        for named in stores {
            let readers: Vec<usize> = covered
                .iter()
                .copied()
                .filter(|child| {
                    self.children[child]
                        .reads
                        .iter()
                        .any(|read| read.name == named.name)
                })
                .collect();
            let asked: Vec<usize> = (0..keys.len())
                .filter(|&i| readers.iter().any(|child| absent[child][i]))
                .collect();
            if asked.is_empty() {
                continue;
            }
            let found = Self::absent_from(
                &asked.iter().map(|&i| keys[i]).collect::<Vec<_>>(),
                core::slice::from_ref(named),
            )
            .await;
            let still: HashSet<usize> = found.into_iter().map(|j| asked[j]).collect();
            for &i in &asked {
                if !still.contains(&i) {
                    for child in &readers {
                        if let Some(flags) = absent.get_mut(child) {
                            flags[i] = false;
                        }
                    }
                }
            }
        }
        let mut children = HashMap::new();
        let now = Instant::now();
        for child in covered {
            let reach = &self.children[&child];
            let lacking: Vec<usize> = absent[&child]
                .iter()
                .enumerate()
                .filter_map(|(i, a)| a.then_some(i))
                .collect();
            if lacking.is_empty() && unreadable.is_empty() && self.verified_ttl.is_some() {
                let mut verified = self.verified.lock();
                for digest in &walked {
                    verified.put((child, *digest), now);
                }
            }
            children.insert(
                child,
                ChildAbsent {
                    bytes: lacking.iter().map(|&i| keys[i].size_bytes()).sum(),
                    absent: lacking,
                    reads_up: reach.reads.iter().any(Named::is_up),
                    copy_to_up: reach.copy_to.iter().any(Named::is_up),
                },
            );
        }
        Ok(Survey {
            keys,
            walked,
            unreadable,
            children,
            program,
        })
    }

    /// THE PRESENCE RULE for one action going to `child`: what it found and
    /// copied, or why the action cannot go (`FailedPrecondition`: an input in
    /// no store that is up; `Unavailable`: no store took a copy). A survey of
    /// the action that covered `child` stands for its walk and its checks.
    pub(crate) async fn ensure(
        &self,
        child: usize,
        child_name: &str,
        action_info: &ActionInfo,
        survey: Option<&Survey>,
    ) -> Result<ReachReport, Error> {
        let Some(reach) = self.children.get(&child) else {
            return Ok(ReachReport::default());
        };
        let started = Instant::now();
        self.checked_actions.fetch_add(1, Ordering::Relaxed);
        let surveyed = survey.and_then(|s| s.children.get(&child).map(|c| (s, c)));
        let (keys, walked, unreadable, absent) = if let Some((s, c)) = surveyed {
            (
                s.keys.clone(),
                s.walked.clone(),
                s.unreadable.clone(),
                c.absent.clone(),
            )
        } else {
            let (keys, walked, unreadable) = self.inputs(&[child], action_info).await?;
            let absent = Self::absent_from(&keys, &reach.reads).await;
            (keys, walked, unreadable, absent)
        };
        let absent_keys: Vec<DigestInfo> = absent.iter().map(|&i| keys[i]).collect();
        let in_source = Self::absent_from(&absent_keys, core::slice::from_ref(&self.source)).await;
        let mut misses: Vec<DigestInfo> = in_source.iter().map(|&i| absent_keys[i]).collect();
        misses.extend(unreadable);
        if !misses.is_empty() {
            self.refused_actions.fetch_add(1, Ordering::Relaxed);
            let named: Vec<String> = misses
                .iter()
                .take(NAMED_MISSES)
                .map(ToString::to_string)
                .collect();
            warn!(
                child = child_name,
                action = %action_info.digest(),
                missing = misses.len(),
                "platform_router reach: inputs are in no store that is up"
            );
            // THE CLIENT UPLOADS THEM AGAIN (T380): every missing input is a
            // `MISSING` violation of the `FAILED_PRECONDITION` the client is
            // told (`ErrorContext::MissingDigests`), which Bazel answers by
            // uploading those blobs and retrying the action; with only a
            // message it failed the build.
            return Err(make_err!(
                Code::FailedPrecondition,
                "{} inputs of action {} are in no store that is up, so '{child_name}' cannot read them: {}{}",
                misses.len(),
                action_info.digest(),
                named.join(", "),
                if misses.len() > NAMED_MISSES {
                    ", ..."
                } else {
                    ""
                }
            )
            .with_context(ErrorContext::MissingDigests {
                digests: misses
                    .iter()
                    .map(|d| {
                        (
                            d.packed_hash().to_string(),
                            i64::try_from(d.size_bytes()).unwrap_or(i64::MAX),
                        )
                    })
                    .collect(),
                digest_function: action_info
                    .unique_qualifier
                    .digest_function()
                    .resource_name_segment()
                    .map(str::to_string),
            }));
        }
        let mut report = ReachReport {
            inputs: keys.len(),
            absent: absent_keys.len(),
            ..ReachReport::default()
        };
        let copies: Vec<(DigestInfo, Copied)> = stream::iter(absent_keys)
            .map(|digest| async move { (digest, self.copy_in(digest, &reach.copy_to).await) })
            .buffer_unordered(COPY_CONCURRENCY)
            .collect()
            .await;
        for (digest, copy) in copies {
            let (into, bytes) = copy.err_tip(|| {
                format!(
                    "platform_router reach: copying an input of action {} for '{child_name}'",
                    action_info.digest()
                )
            })?;
            report.copied += 1;
            report.copied_bytes += bytes;
            report.into.insert(into);
            if report.named.len() < NAMED_COPIES {
                report.named.push(digest.to_string());
            }
        }
        self.copied_blobs
            .fetch_add(report.copied as u64, Ordering::Relaxed);
        self.copied_bytes
            .fetch_add(report.copied_bytes, Ordering::Relaxed);
        if self.verified_ttl.is_some() {
            let now = Instant::now();
            let mut verified = self.verified.lock();
            for digest in walked {
                verified.put((child, digest), now);
            }
        }
        info!(
            child = child_name,
            action = %action_info.digest(),
            inputs = report.inputs,
            absent = report.absent,
            copied = report.copied,
            copied_bytes = report.copied_bytes,
            into = ?report.into,
            copied_digests = ?report.named,
            surveyed = surveyed.is_some(),
            ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "platform_router reach: the action's inputs are in its child's reach"
        );
        Ok(report)
    }
}
