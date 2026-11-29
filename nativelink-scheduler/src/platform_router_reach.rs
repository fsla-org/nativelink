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
use nativelink_error::{Code, Error, ResultExt, make_err, make_input_err};
use nativelink_metric::MetricsComponent;
use nativelink_proto::build::bazel::remote::execution::v2::Directory;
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
    /// `child`'s reach: the blobs (sizes above zero: the empty blob is always
    /// present), the directories read, and the directories no store holds.
    async fn inputs(
        &self,
        child: usize,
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
                .filter(|digest| seen.insert(*digest) && !self.is_verified(child, digest, now))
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

    /// One blob into the first store of `copy_to` that is up and takes it.
    async fn copy_in(&self, digest: DigestInfo, copy_to: &[Named]) -> Result<(String, u64), Error> {
        let mut why = Vec::new();
        for target in copy_to {
            if !target.is_up() {
                why.push(format!("'{}' is down", target.name));
                continue;
            }
            match self.copy(digest, target).await {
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

    /// THE PRESENCE RULE for one action going to `child`: what it found and
    /// copied, or why the action cannot go (`FailedPrecondition`: an input in
    /// no store that is up; `Unavailable`: no store took a copy).
    pub(crate) async fn ensure(
        &self,
        child: usize,
        child_name: &str,
        action_info: &ActionInfo,
    ) -> Result<ReachReport, Error> {
        let Some(reach) = self.children.get(&child) else {
            return Ok(ReachReport::default());
        };
        let started = Instant::now();
        self.checked_actions.fetch_add(1, Ordering::Relaxed);
        let (keys, walked, unreadable) = self.inputs(child, action_info).await?;
        let absent = Self::absent_from(&keys, &reach.reads).await;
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
            ));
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
            ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX),
            "platform_router reach: the action's inputs are in its child's reach"
        );
        Ok(report)
    }
}
