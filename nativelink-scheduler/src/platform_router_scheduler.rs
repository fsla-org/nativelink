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

use core::future::Future;
use core::hash::BuildHasher;
use core::num::NonZeroUsize;
use core::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use core::time::Duration;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use lru::LruCache;
use nativelink_config::schedulers::{PlacerSpec, PlatformRouteValue, PlatformRouterSpec};
use nativelink_error::{Code, Error, ResultExt, make_err, make_input_err};
use nativelink_metric::{MetricsComponent, RootMetricsComponent};
use nativelink_store::store_manager::StoreManager;
use nativelink_util::action_messages::{
    ActionInfo, ActionResult, ActionStage, ActionState, OperationId,
};
use nativelink_util::background_spawn;
use nativelink_util::operation_state_manager::{
    ActionStateResult, ActionStateResultStream, ClientStateManager, OperationFilter,
};
use nativelink_util::origin_event::{
    BAZEL_METADATA_KEY, OriginMetadata, request_metadata_from_baggage,
};
use nativelink_util::telemetry::ClientHeaders;
use opentelemetry::baggage::BaggageExt;
use parking_lot::Mutex;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tracing::{debug, info, warn};

use crate::known_platform_property_provider::KnownPlatformPropertyProvider;
use crate::platform_router_reach::{Reach, Survey};

/// Where a route sends an action: one child, or the placer's choice among
/// several.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Target {
    One(usize),
    Place(Vec<usize>),
}

/// One route: the properties it requires and where it sends an action.
#[derive(Debug)]
struct Route {
    platform_properties: Vec<(String, PlatformRouteValue)>,
    target: Target,
}

impl Route {
    fn matches(&self, platform_properties: &HashMap<String, String>) -> bool {
        self.platform_properties.iter().all(|(name, wanted)| {
            platform_properties
                .get(name)
                .is_some_and(|value| match wanted {
                    PlatformRouteValue::One(one) => one == value,
                    PlatformRouteValue::AnyOf(any_of) => any_of.contains(value),
                })
        })
    }
}

/// How long a `done` the placer refused to hear is retried, the first pause
/// between tries, and the longest.
const END_RETRY_FOR: Duration = Duration::from_secs(30);
const END_RETRY_FIRST: Duration = Duration::from_millis(100);
const END_RETRY_LONGEST: Duration = Duration::from_secs(2);

/// The placer's client (`PlacerSpec`): one JSON line out, one back, per
/// connection to its Unix socket.
#[derive(Debug, Clone)]
struct Placer {
    socket: PathBuf,
    timeout: Duration,
    max_retries: u32,
    check_interval: Duration,
    /// The client headers handed on, lowercase.
    headers: Vec<String>,
}

impl Placer {
    fn new(spec: &PlacerSpec) -> Self {
        Self {
            socket: PathBuf::from(&spec.socket),
            timeout: Duration::from_secs(spec.timeout_s.max(1)),
            max_retries: spec.max_retries,
            check_interval: Duration::from_secs(spec.check_interval_s.max(1)),
            headers: spec
                .headers
                .iter()
                .map(|name| name.to_lowercase())
                .collect(),
        }
    }

    /// The headers of the request being served that the placer is handed.
    fn client_headers(&self) -> BTreeMap<String, String> {
        let context = opentelemetry::Context::current();
        let Some(all) = context.get::<ClientHeaders>() else {
            return BTreeMap::new();
        };
        self.headers
            .iter()
            .filter_map(|name| all.0.get(name).map(|value| (name.clone(), value.clone())))
            .collect()
    }

    /// One request and its answer, bounded by `timeout`: past it, or when
    /// the placer cannot be reached or answers no JSON object, `Unavailable`.
    async fn ask(&self, request: &Value) -> Result<serde_json::Map<String, Value>, Error> {
        self.ask_once(request).await.map_err(|(error, _)| error)
    }

    /// `ask`, and with a failure whether it was the connect that failed (the
    /// placer heard nothing, so the request may be sent again).
    async fn ask_once(
        &self,
        request: &Value,
    ) -> Result<serde_json::Map<String, Value>, (Error, bool)> {
        let connected = core::sync::atomic::AtomicBool::new(false);
        let exchange = async {
            let mut stream = tokio::net::UnixStream::connect(&self.socket)
                .await
                .map_err(|err| Error::from_std_err(Code::Unavailable, &err))?;
            connected.store(true, Ordering::Relaxed);
            let mut line = serde_json::to_vec(request)
                .map_err(|err| Error::from_std_err(Code::Internal, &err))?;
            line.push(b'\n');
            stream
                .write_all(&line)
                .await
                .map_err(|err| Error::from_std_err(Code::Unavailable, &err))?;
            let mut answer = String::new();
            BufReader::new(stream)
                .read_line(&mut answer)
                .await
                .map_err(|err| Error::from_std_err(Code::Unavailable, &err))?;
            match serde_json::from_str::<Value>(&answer) {
                Ok(Value::Object(object)) => Ok(object),
                _ => Err(make_err!(
                    Code::Unavailable,
                    "the placer answered no JSON object: {answer:?}"
                )),
            }
        };
        let outcome = tokio::time::timeout(self.timeout, exchange).await;
        let refused = !connected.load(Ordering::Relaxed);
        match outcome {
            Ok(answer) => answer.map_err(|err| {
                (
                    err.append(format!(
                        "platform_router's placer at {}",
                        self.socket.display()
                    )),
                    refused,
                )
            }),
            Err(_) => Err((
                make_err!(
                    Code::Unavailable,
                    "platform_router's placer at {} did not answer within {} s",
                    self.socket.display(),
                    self.timeout.as_secs()
                ),
                refused,
            )),
        }
    }

    /// Tell the placer an attempt ended (`done`): the request goes once at
    /// once; a connect the placer refused (its socket backlog full, or it is
    /// restarting) is tried again with a growing pause for up to
    /// `END_RETRY_FOR`, from a task of its own so the action's completion
    /// never waits on it. A request that was sent is never sent again.
    async fn tell_end(&self, request: Value, what: &'static str) {
        let error = match self.ask_once(&request).await {
            Ok(_) => return,
            Err((error, false)) => {
                warn!(?error, "{what}");
                return;
            }
            Err((error, true)) => error,
        };
        if tokio::runtime::Handle::try_current().is_err() {
            warn!(?error, "{what}");
            return;
        }
        let placer = self.clone();
        background_spawn!("platform_router_end_retry", async move {
            let started = Instant::now();
            let mut pause = END_RETRY_FIRST;
            let mut error = error;
            loop {
                if started.elapsed() + pause > END_RETRY_FOR {
                    warn!(
                        ?error,
                        "{what}, after retrying for {} s",
                        END_RETRY_FOR.as_secs()
                    );
                    return;
                }
                tokio::time::sleep(pause).await;
                pause = (pause * 2).min(END_RETRY_LONGEST);
                match placer.ask_once(&request).await {
                    Ok(_) => return,
                    Err((next, true)) => error = next,
                    Err((next, false)) => {
                        warn!(error = ?next, "{what}");
                        return;
                    }
                }
            }
        });
    }
}

/// How an attempt of a placed action ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Outcome {
    /// The command ran and has a result, whatever its exit code.
    Result,
    /// A result from the action cache.
    Cached,
    /// The command ran past its timeout: its result, never retried.
    Timeout,
    /// The operation's last watcher went away before the attempt ended (the
    /// client cancelled or disconnected): nobody waits for it any more.
    Cancelled,
    /// No result: a lost worker, no worker, a store fault, or the placer's
    /// word that the scheduler's workers will not come.
    Fault,
}

impl Outcome {
    const fn name(self) -> &'static str {
        match self {
            Self::Result => "result",
            Self::Cached => "cached",
            Self::Timeout => "timeout",
            Self::Cancelled => "cancelled",
            Self::Fault => "fault",
        }
    }

    fn of(stage: &ActionStage) -> Option<Self> {
        match stage {
            ActionStage::Completed(result) => Some(match &result.error {
                None => Self::Result,
                Some(error) if error.code == Code::DeadlineExceeded => Self::Timeout,
                Some(_) => Self::Fault,
            }),
            ActionStage::CompletedFromCache(_) => Some(Self::Cached),
            _ => None,
        }
    }
}

/// Seconds between two of a result's timestamps, where both are set.
fn seconds_between(start: SystemTime, end: SystemTime) -> Option<f64> {
    if start == UNIX_EPOCH || end == UNIX_EPOCH {
        return None;
    }
    end.duration_since(start).ok().map(|d| d.as_secs_f64())
}

/// A result's timestamp as seconds since the epoch, where it is set.
fn epoch_seconds(at: SystemTime) -> Option<f64> {
    if at == UNIX_EPOCH {
        return None;
    }
    at.duration_since(UNIX_EPOCH).ok().map(|d| d.as_secs_f64())
}

/// Where a placed action is now: its attempt, the child running it and the
/// child's own name for it.
#[derive(Debug)]
struct PlacementState {
    attempt: u32,
    child: usize,
    child_operation_id: OperationId,
    tried: Vec<usize>,
    /// The attempts whose end the placer has heard.
    reported: HashSet<u32>,
}

/// What a step is, as Bazel names it in the `RequestMetadata` it sends with
/// every Execute (`build.bazel.remote.execution.v2.RequestMetadata`): the
/// action's mnemonic, its target's label and its configuration's id. The
/// placer keys a step's history by them; a client that sends none places
/// all the same.
#[derive(Debug, Default, Clone, PartialEq, Eq)]
struct StepIdentity {
    mnemonic: Option<String>,
    target: Option<String>,
    configuration: Option<String>,
}

impl StepIdentity {
    /// The request being served's, from the baggage the origin middleware
    /// decodes Bazel's header into; each empty field `None`.
    fn current() -> Self {
        let context = opentelemetry::Context::current();
        let Some(metadata) = context
            .baggage()
            .get(BAZEL_METADATA_KEY)
            .and_then(|value| request_metadata_from_baggage(value.as_str()).ok())
        else {
            return Self::default();
        };
        let some = |text: String| (!text.is_empty()).then_some(text);
        Self {
            mnemonic: some(metadata.action_mnemonic),
            target: some(metadata.target_id),
            configuration: some(metadata.configuration_id),
        }
    }
}

/// A placed action: what it is, its candidates, and where it is now.
#[derive(Debug)]
struct Placement {
    /// The operation's id as the client knows it: its first attempt's.
    client_operation_id: OperationId,
    /// The operation's id as the placer knows it, every attempt: the id the
    /// router was handed, before a child that names its own (a grpc child)
    /// renamed it for the client.
    placer_id: OperationId,
    action_info: Arc<ActionInfo>,
    candidates: Vec<usize>,
    /// The client headers the placer is handed (`PlacerSpec::headers`), from
    /// the action's first request.
    headers: BTreeMap<String, String>,
    /// What Bazel's `RequestMetadata` says the action is, from its first
    /// request: its mnemonic, its target's label and its configuration's id,
    /// each `None` where the client sent none (`StepIdentity::current`).
    identity: StepIdentity,
    state: async_lock::Mutex<PlacementState>,
    /// The `PlacedActionStateResult`s alive for the operation: when the last
    /// goes before its attempt ended, the placer hears that attempt end
    /// (`Outcome::Cancelled`) and lets its reservation go.
    watchers: AtomicUsize,
}

/// An attempt the placer placed whose end it has not heard: dropped armed (the
/// add to its child abandoned midway, as when Bazel cancels the step while its
/// inputs are copied or its child is asked), the placer is told it ended
/// `cancelled`, so its reservation goes.
struct Unreported {
    placer: Option<Placer>,
    done: Value,
}

impl Unreported {
    /// Its end told by the caller (or handed on to a watcher).
    fn disarm(mut self) {
        self.placer = None;
    }
}

impl Drop for Unreported {
    fn drop(&mut self) {
        let Some(placer) = self.placer.take() else {
            return;
        };
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let done = core::mem::take(&mut self.done);
        background_spawn!("platform_router_add_abandoned", async move {
            placer
                .tell_end(
                    done,
                    "platform_router could not tell the placer an abandoned attempt ended",
                )
                .await;
        });
    }
}

/// What the router and the action state results it hands out share.
#[derive(MetricsComponent)]
struct Shared {
    child_names: Vec<String>,
    children: Vec<Arc<dyn KnownPlatformPropertyProvider>>,
    /// How long a child may take to answer (`child_timeout_s`); None: no limit.
    child_timeout: Option<Duration>,
    placer: Option<Placer>,
    /// THE PRESENCE RULE (`ReachSpec`): what each child reads, and the copy
    /// of an input it lacks before the action goes to it.
    reach: Option<Reach>,
    /// The child each recently added operation went to, by client operation id.
    operations: Mutex<LruCache<OperationId, usize>>,
    /// Each recently placed operation, by the id the client knows.
    placements: Mutex<LruCache<OperationId, Arc<Placement>>>,
    #[metric(help = "Actions sent to a child scheduler by a route or the default.")]
    routed_actions: AtomicU64,
    #[metric(help = "Actions refused because no route matched and no default is set.")]
    unrouted_actions: AtomicU64,
    #[metric(
        help = "Operation lookups that had to ask every child (the operation was not remembered)."
    )]
    probed_lookups: AtomicU64,
    #[metric(help = "Child calls abandoned past child_timeout_s.")]
    child_timeouts: AtomicU64,
    #[metric(help = "Actions the placer placed (each attempt counts).")]
    placed_attempts: AtomicU64,
    #[metric(help = "Actions the placer refused.")]
    refused_placements: AtomicU64,
    #[metric(help = "Attempts placed again after one ended without a result.")]
    retried_attempts: AtomicU64,
}

impl Shared {
    /// `call`, a call to child `child`, bounded by `child_timeout`: past it an
    /// `Unavailable` error naming the child and what it was asked.
    async fn bounded<T>(
        &self,
        child: usize,
        what: &str,
        call: impl Future<Output = Result<T, Error>>,
    ) -> Result<T, Error> {
        let Some(limit) = self.child_timeout else {
            return call.await;
        };
        if let Ok(answer) = tokio::time::timeout(limit, call).await {
            return answer;
        }
        self.child_timeouts.fetch_add(1, Ordering::Relaxed);
        Err(make_err!(
            Code::Unavailable,
            "platform_router child '{}' did not answer {what} within {} s (child_timeout_s)",
            self.child_names[child],
            limit.as_secs()
        ))
    }

    /// THE PRESENCE RULE before an action goes to `child` (a no-op without
    /// `reach` or for a child it does not name), on the action's survey where
    /// it was placed.
    async fn ensure_reach(
        &self,
        child: usize,
        action_info: &ActionInfo,
        survey: Option<&Survey>,
    ) -> Result<(), Error> {
        let Some(reach) = &self.reach else {
            return Ok(());
        };
        if !reach.covers(child) {
            return Ok(());
        }
        reach
            .ensure(child, &self.child_names[child], action_info, survey)
            .await
            .map(|_| ())
    }

    /// The survey of a placed action's candidates (`Reach::survey`), or None
    /// without `reach` or where its inputs cannot be read (the presence rule
    /// then refuses it on its child, naming why).
    async fn survey(&self, placement: &Placement) -> Option<Survey> {
        let reach = self.reach.as_ref()?;
        match reach
            .survey(&placement.candidates, &placement.action_info)
            .await
        {
            Ok(survey) => Some(survey),
            Err(error) => {
                warn!(
                    ?error,
                    digest = %placement.action_info.digest(),
                    "platform_router could not survey a placed action's inputs"
                );
                None
            }
        }
    }

    fn placer(&self) -> Result<&Placer, Error> {
        self.placer
            .as_ref()
            .ok_or_else(|| make_input_err!("platform_router has a placed route and no placer"))
    }

    fn names(&self, children: &[usize]) -> Vec<String> {
        children
            .iter()
            .map(|child| self.child_names[*child].clone())
            .collect()
    }

    /// The placer's choice for `attempt` of the action among its candidates
    /// (`tried` the children of its earlier attempts, `why` how the last one
    /// ended, `survey` what each candidate lacks of its inputs and the program
    /// it runs); its refusal is `FailedPrecondition` with its words.
    async fn place(
        &self,
        placement: &Placement,
        operation: &OperationId,
        attempt: u32,
        tried: &[usize],
        why: Option<&str>,
        survey: Option<&Survey>,
    ) -> Result<usize, Error> {
        let info = &placement.action_info;
        let properties: BTreeMap<_, _> = info.platform_properties.iter().collect();
        let absent: BTreeMap<&str, Value> = survey
            .map(|survey| {
                survey
                    .children
                    .iter()
                    .map(|(child, lacking)| {
                        (
                            self.child_names[*child].as_str(),
                            json!({
                                "blobs": lacking.blobs(),
                                "bytes": lacking.bytes,
                                "reads_up": lacking.reads_up,
                                "copy_to_up": lacking.copy_to_up,
                            }),
                        )
                    })
                    .collect()
            })
            .unwrap_or_default();
        let answer = self
            .placer()?
            .ask(&json!({
                "op": "place",
                "operation": operation.to_string(),
                "action_digest": info.digest().to_string(),
                "command_digest": info.command_digest.to_string(),
                "properties": properties,
                "timeout_s": info.timeout.as_secs_f64(),
                "candidates": self.names(&placement.candidates),
                "attempt": attempt,
                "tried": self.names(tried),
                "why": why,
                "headers": placement.headers,
                "absent": absent,
                "program": survey.and_then(|survey| survey.program.as_deref()),
                "mnemonic": placement.identity.mnemonic,
                "target": placement.identity.target,
                "configuration": placement.identity.configuration,
            }))
            .await?;
        if let Some(Value::String(name)) = answer.get("scheduler") {
            let chosen = placement
                .candidates
                .iter()
                .copied()
                .find(|child| &self.child_names[*child] == name);
            return chosen.ok_or_else(|| {
                make_err!(
                    Code::Internal,
                    "the placer chose '{name}', which is not one of the route's schedulers {:?}",
                    self.names(&placement.candidates)
                )
            });
        }
        self.refused_placements.fetch_add(1, Ordering::Relaxed);
        let why = answer
            .get("refused")
            .and_then(Value::as_str)
            .map_or_else(|| format!("the placer answered {answer:?}"), str::to_string);
        Err(make_err!(
            Code::FailedPrecondition,
            "No provider takes this action (attempt {attempt}): {why}"
        ))
    }

    /// Places `attempt` of the action and adds it to the child chosen, placing
    /// again while the child refuses it and retries are left. The child, its
    /// result and its own name for the operation.
    async fn dispatch(
        &self,
        placement: &Placement,
        mut attempt: u32,
        tried: &mut Vec<usize>,
        mut why: Option<String>,
    ) -> Result<(u32, usize, Box<dyn ActionStateResult>, OperationId), Error> {
        let max_retries = self.placer()?.max_retries;
        loop {
            let began = Instant::now();
            let survey = self.survey(placement).await;
            let surveyed = began.elapsed();
            let child = self
                .place(
                    placement,
                    &placement.placer_id,
                    attempt,
                    tried,
                    why.as_deref(),
                    survey.as_ref(),
                )
                .await?;
            let placed = began.elapsed();
            self.placed_attempts.fetch_add(1, Ordering::Relaxed);
            if attempt > 0 {
                self.retried_attempts.fetch_add(1, Ordering::Relaxed);
            }
            let unreported = Unreported {
                placer: self.placer.clone(),
                done: self.done_request(
                    placement,
                    child,
                    attempt,
                    Outcome::Cancelled,
                    None,
                    Some("the add of the attempt to its child was abandoned (cancelled or its client gone)"),
                    false,
                ),
            };
            let name = &self.child_names[child];
            info!(
                child = name,
                attempt,
                digest = %placement.action_info.digest(),
                survey_us = u64::try_from(surveyed.as_micros()).unwrap_or(u64::MAX),
                placer_us = u64::try_from(placed.saturating_sub(surveyed).as_micros()).unwrap_or(u64::MAX),
                "platform_router placed action"
            );
            let added = async {
                self.ensure_reach(child, &placement.action_info, survey.as_ref())
                    .await?;
                let result = self
                    .bounded(
                        child,
                        "an action",
                        self.children[child].add_action(
                            placement.client_operation_id.clone(),
                            placement.action_info.clone(),
                        ),
                    )
                    .await?;
                let (state, _) = result.as_state().await?;
                Ok::<_, Error>((result, state.client_operation_id.clone()))
            }
            .await;
            match added {
                Ok((result, child_operation_id)) => {
                    // Its end is the watcher's to tell from here (no await
                    // comes before the caller makes one).
                    unreported.disarm();
                    self.routed_actions.fetch_add(1, Ordering::Relaxed);
                    return Ok((attempt, child, result, child_operation_id));
                }
                Err(error) => {
                    let error = error.append(format!(
                        "In PlatformRouterScheduler::add_action to '{name}'"
                    ));
                    let retry = attempt < max_retries;
                    self.report(
                        placement,
                        child,
                        attempt,
                        Outcome::Fault,
                        None,
                        Some(&error.message_string()),
                        retry,
                    )
                    .await;
                    unreported.disarm();
                    if !retry {
                        return Err(error);
                    }
                    tried.push(child);
                    why = Some(error.message_string());
                    attempt += 1;
                }
            }
        }
    }

    /// The placer told how an attempt ended (best effort: an unreachable
    /// placer is logged, never the action's failure).
    #[allow(clippy::too_many_arguments)]
    async fn report(
        &self,
        placement: &Placement,
        child: usize,
        attempt: u32,
        outcome: Outcome,
        result: Option<&ActionResult>,
        error: Option<&str>,
        retried: bool,
    ) {
        let Ok(placer) = self.placer() else {
            return;
        };
        let request = self.done_request(placement, child, attempt, outcome, result, error, retried);
        placer
            .tell_end(
                request,
                "platform_router could not tell the placer how an attempt ended",
            )
            .await;
    }

    /// The placer's `done` request for an attempt's end.
    #[allow(clippy::too_many_arguments)]
    fn done_request(
        &self,
        placement: &Placement,
        child: usize,
        attempt: u32,
        outcome: Outcome,
        result: Option<&ActionResult>,
        error: Option<&str>,
        retried: bool,
    ) -> Value {
        let metadata = result.map(|result| &result.execution_metadata);
        json!({
            "op": "done",
            "operation": placement.placer_id.to_string(),
            "scheduler": self.child_names[child],
            "attempt": attempt,
            "command_digest": placement.action_info.command_digest.to_string(),
            "outcome": outcome.name(),
            "exit_code": result.map(|result| result.exit_code),
            "error": error.map(str::to_string).or_else(|| {
                result.and_then(|result| result.error.as_ref().map(Error::message_string))
            }),
            "duration_s": metadata.and_then(|m| {
                seconds_between(m.worker_start_timestamp, m.worker_completed_timestamp)
            }),
            "run_s": metadata.and_then(|m| {
                seconds_between(m.execution_start_timestamp, m.execution_completed_timestamp)
            }),
            "staging_s": metadata.and_then(|m| {
                seconds_between(m.input_fetch_start_timestamp, m.input_fetch_completed_timestamp)
            }),
            "queued_at": metadata.and_then(|m| epoch_seconds(m.queued_timestamp)),
            "worker_start_at": metadata.and_then(|m| epoch_seconds(m.worker_start_timestamp)),
            "worker": metadata.map(|m| m.worker.clone()),
            "retried": retried,
        })
    }

    /// The placer's word on an attempt waiting in its child's queue: a fault
    /// (its workers will not come), or None.
    async fn check(&self, placement: &Placement, child: usize, attempt: u32) -> Option<String> {
        let placer = self.placer().ok()?;
        match placer
            .ask(&json!({
                "op": "check",
                "operation": placement.placer_id.to_string(),
                "scheduler": self.child_names[child],
                "attempt": attempt,
            }))
            .await
        {
            Ok(answer) => answer
                .get("fault")
                .and_then(Value::as_str)
                .map(str::to_string),
            Err(error) => {
                debug!(?error, "platform_router could not check a queued placement");
                None
            }
        }
    }
}

/// Sends each action to the first child scheduler whose route matches the
/// action's platform properties (else the default child) -- a placed route's
/// to the child its placer chooses -- and each lookup of an operation to the
/// child that holds it.
#[derive(MetricsComponent)]
pub struct PlatformRouterScheduler {
    routes: Vec<Route>,
    default_child: Option<usize>,
    known_properties: Mutex<HashMap<String, Vec<String>>>,
    #[metric(group = "platform_router")]
    shared: Arc<Shared>,
}

impl core::fmt::Debug for PlatformRouterScheduler {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("PlatformRouterScheduler")
            .field("routes", &self.routes)
            .field("default_child", &self.default_child)
            .field("child_names", &self.shared.child_names)
            .field("child_timeout", &self.shared.child_timeout)
            .field("placer", &self.shared.placer)
            .finish_non_exhaustive()
    }
}

impl PlatformRouterScheduler {
    /// `schedulers` must hold every scheduler the spec names, by name. A spec
    /// with `reach` needs its stores: `new_with_stores`.
    pub fn new<S: BuildHasher>(
        spec: &PlatformRouterSpec,
        schedulers: &HashMap<String, Arc<dyn KnownPlatformPropertyProvider>, S>,
    ) -> Result<Self, Error> {
        Self::new_with_stores(spec, schedulers, None)
    }

    /// As `new`, the `reach` stores (`ReachSpec`) found in `store_manager`.
    pub fn new_with_stores<S: BuildHasher>(
        spec: &PlatformRouterSpec,
        schedulers: &HashMap<String, Arc<dyn KnownPlatformPropertyProvider>, S>,
        store_manager: Option<&StoreManager>,
    ) -> Result<Self, Error> {
        let mut child_names: Vec<String> = Vec::new();
        let mut children: Vec<Arc<dyn KnownPlatformPropertyProvider>> = Vec::new();
        let mut child_index = |name: &str, what: &str| -> Result<usize, Error> {
            if let Some(index) = child_names.iter().position(|known| known == name) {
                return Ok(index);
            }
            let scheduler = schedulers.get(name).ok_or_else(|| {
                make_input_err!(
                    "platform_router {what} names scheduler '{name}', which is not an action scheduler in the top-level `schedulers` list"
                )
            })?;
            child_names.push(name.to_string());
            children.push(scheduler.clone());
            Ok(children.len() - 1)
        };
        let mut routes = Vec::with_capacity(spec.routes.len());
        for (index, route) in spec.routes.iter().enumerate() {
            let what = format!("route {index}");
            let target = match (route.scheduler.is_empty(), route.place.is_empty()) {
                (false, true) => Target::One(child_index(&route.scheduler, &what)?),
                (true, false) => {
                    if spec.placer.is_none() {
                        return Err(make_input_err!(
                            "platform_router {what} places its actions (`place`) and the router has no `placer`"
                        ));
                    }
                    let mut place = Vec::with_capacity(route.place.len());
                    for name in &route.place {
                        let child = child_index(name, &what)?;
                        if place.contains(&child) {
                            return Err(make_input_err!(
                                "platform_router {what} names scheduler '{name}' twice in `place`"
                            ));
                        }
                        place.push(child);
                    }
                    Target::Place(place)
                }
                _ => {
                    return Err(make_input_err!(
                        "platform_router {what} names one `scheduler` or a `place` list, never both nor neither"
                    ));
                }
            };
            // Sorted so the Debug output and the error messages are stable.
            let platform_properties: BTreeMap<_, _> = route
                .platform_properties
                .iter()
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect();
            routes.push(Route {
                platform_properties: platform_properties.into_iter().collect(),
                target,
            });
        }
        let default_child = spec
            .default_scheduler
            .as_deref()
            .map(|name| child_index(name, "default_scheduler"))
            .transpose()?;
        if children.is_empty() {
            return Err(make_input_err!(
                "platform_router needs at least one route or a default_scheduler"
            ));
        }
        let capacity = NonZeroUsize::new(spec.max_tracked_operations)
            .err_tip(|| "platform_router max_tracked_operations must be above zero")?;
        let reach = match (&spec.reach, store_manager) {
            (None, _) => None,
            (Some(_), None) => {
                return Err(make_input_err!(
                    "platform_router reach needs the server's stores (PlatformRouterScheduler::new_with_stores)"
                ));
            }
            (Some(reach), Some(store_manager)) => Some(Reach::new(
                reach,
                |name| child_names.iter().position(|known| known == name),
                store_manager,
            )?),
        };
        Ok(Self {
            routes,
            default_child,
            known_properties: Mutex::new(HashMap::new()),
            shared: Arc::new(Shared {
                child_names,
                children,
                child_timeout: (spec.child_timeout_s != 0)
                    .then(|| Duration::from_secs(spec.child_timeout_s)),
                placer: spec.placer.as_ref().map(Placer::new),
                reach,
                operations: Mutex::new(LruCache::new(capacity)),
                placements: Mutex::new(LruCache::new(capacity)),
                routed_actions: AtomicU64::new(0),
                unrouted_actions: AtomicU64::new(0),
                probed_lookups: AtomicU64::new(0),
                child_timeouts: AtomicU64::new(0),
                placed_attempts: AtomicU64::new(0),
                refused_placements: AtomicU64::new(0),
                retried_attempts: AtomicU64::new(0),
            }),
        })
    }

    /// Where an action with these platform properties goes.
    fn route(&self, platform_properties: &HashMap<String, String>) -> Result<Target, Error> {
        if let Some(route) = self
            .routes
            .iter()
            .find(|route| route.matches(platform_properties))
        {
            return Ok(route.target.clone());
        }
        self.default_child.map(Target::One).ok_or_else(|| {
            self.shared
                .unrouted_actions
                .fetch_add(1, Ordering::Relaxed);
            let sorted: BTreeMap<_, _> = platform_properties.iter().collect();
            make_err!(
                Code::InvalidArgument,
                "No platform_router route matches the action's platform properties {sorted:?} and no default_scheduler is set; routes: {:?}",
                self.routes
                    .iter()
                    .map(|route| (&route.platform_properties, self.target_names(&route.target)))
                    .collect::<Vec<_>>()
            )
        })
    }

    fn target_names(&self, target: &Target) -> Vec<String> {
        match target {
            Target::One(child) => vec![self.shared.child_names[*child].clone()],
            Target::Place(children) => self.shared.names(children),
        }
    }

    async fn inner_get_known_properties(&self, instance_name: &str) -> Result<Vec<String>, Error> {
        if let Some(known) = self.known_properties.lock().get(instance_name) {
            return Ok(known.clone());
        }
        let shared = &self.shared;
        // Every child's properties, and the ones the routes match on: an
        // action may carry any of them.
        let mut known: HashSet<String> = self
            .routes
            .iter()
            .flat_map(|route| {
                route
                    .platform_properties
                    .iter()
                    .map(|(name, _)| name.clone())
            })
            .collect();
        let mut first_error = None;
        let mut answered = 0;
        for (index, (name, child)) in shared.child_names.iter().zip(&shared.children).enumerate() {
            match shared
                .bounded(
                    index,
                    "its platform properties",
                    child.get_known_properties(instance_name),
                )
                .await
            {
                Ok(properties) => {
                    answered += 1;
                    known.extend(properties);
                }
                // One unreachable child does not take the others' platforms
                // away; the answer is not cached so a later call asks again.
                Err(error) => {
                    warn!(
                        child = name,
                        ?error,
                        "platform_router child did not list its platform properties"
                    );
                    first_error.get_or_insert(error);
                }
            }
        }
        if answered == 0 {
            return Err(first_error
                .unwrap_or_else(|| make_input_err!("platform_router has no children"))
                .append("In PlatformRouterScheduler::get_known_properties"));
        }
        let mut known: Vec<String> = known.into_iter().collect();
        known.sort();
        if first_error.is_none() {
            self.known_properties
                .lock()
                .insert(instance_name.to_string(), known.clone());
        }
        Ok(known)
    }

    async fn inner_add_action(
        &self,
        client_operation_id: OperationId,
        action_info: Arc<ActionInfo>,
    ) -> Result<Box<dyn ActionStateResult>, Error> {
        let shared = &self.shared;
        let child = match self.route(&action_info.platform_properties)? {
            Target::One(child) => child,
            Target::Place(candidates) => {
                return self
                    .add_placed(client_operation_id, action_info, candidates)
                    .await;
            }
        };
        let name = &shared.child_names[child];
        debug!(child = name, digest = %action_info.digest(), "platform_router routing action");
        shared
            .ensure_reach(child, &action_info, None)
            .await
            .err_tip(|| format!("In PlatformRouterScheduler::add_action to '{name}'"))?;
        let result = shared
            .bounded(
                child,
                "an action",
                shared.children[child].add_action(client_operation_id, action_info),
            )
            .await
            .err_tip(|| format!("In PlatformRouterScheduler::add_action to '{name}'"))?;
        shared.routed_actions.fetch_add(1, Ordering::Relaxed);
        // The child names the operation (a grpc child takes the upstream's
        // name), so its own state says which id later lookups will carry.
        let (state, _) = result
            .as_state()
            .await
            .err_tip(|| format!("In PlatformRouterScheduler::add_action reading '{name}' state"))?;
        shared
            .operations
            .lock()
            .put(state.client_operation_id.clone(), child);
        Ok(result)
    }

    /// An action of a placed route: placed by the placer, added to the child
    /// chosen, and watched (`PlacedActionStateResult`) so an attempt that ends
    /// without a result is placed again and the placer hears each end.
    async fn add_placed(
        &self,
        client_operation_id: OperationId,
        action_info: Arc<ActionInfo>,
        candidates: Vec<usize>,
    ) -> Result<Box<dyn ActionStateResult>, Error> {
        let shared = &self.shared;
        let headers = shared
            .placer
            .as_ref()
            .map(Placer::client_headers)
            .unwrap_or_default();
        let mut placement = Placement {
            placer_id: client_operation_id.clone(),
            client_operation_id,
            action_info,
            candidates,
            headers,
            identity: StepIdentity::current(),
            state: async_lock::Mutex::new(PlacementState {
                attempt: 0,
                child: 0,
                child_operation_id: OperationId::String(String::new()),
                tried: Vec::new(),
                reported: HashSet::new(),
            }),
            watchers: AtomicUsize::new(0),
        };
        let mut tried = Vec::new();
        let (attempt, child, result, child_operation_id) =
            shared.dispatch(&placement, 0, &mut tried, None).await?;
        {
            let state = placement.state.get_mut();
            state.attempt = attempt;
            state.child = child;
            state.child_operation_id = child_operation_id.clone();
            state.tried = tried;
        }
        // A simple child keeps the client's id; one that names its own
        // gives the id the client knows from here on.
        placement.client_operation_id = child_operation_id.clone();
        let placement = Arc::new(placement);
        shared
            .placements
            .lock()
            .put(child_operation_id.clone(), placement.clone());
        shared.operations.lock().put(child_operation_id, child);
        Ok(Box::new(PlacedActionStateResult::new(
            shared.clone(),
            placement,
            result,
            attempt,
            child,
        )))
    }

    async fn inner_filter_operations(
        &self,
        filter: OperationFilter,
    ) -> Result<ActionStateResultStream<'_>, Error> {
        let shared = &self.shared;
        if let Some(client_operation_id) = filter.client_operation_id.clone() {
            let placed = shared.placements.lock().get(&client_operation_id).cloned();
            if let Some(placement) = placed {
                // A placed operation is wherever its latest attempt is, under
                // that child's own name, and watched as at its add.
                let (attempt, child, child_operation_id) = {
                    let state = placement.state.lock().await;
                    (state.attempt, state.child, state.child_operation_id.clone())
                };
                let mut found = shared.children[child]
                    .filter_operations(OperationFilter {
                        client_operation_id: Some(child_operation_id),
                        ..filter
                    })
                    .await
                    .err_tip(|| {
                        format!(
                            "In PlatformRouterScheduler::filter_operations of '{}'",
                            shared.child_names[child]
                        )
                    })?;
                let Some(inner) = found.next().await else {
                    return Ok(stream::empty().boxed());
                };
                let watched: Box<dyn ActionStateResult> = Box::new(PlacedActionStateResult::new(
                    shared.clone(),
                    placement,
                    inner,
                    attempt,
                    child,
                ));
                return Ok(stream::once(async move { watched }).boxed());
            }
            let remembered = shared.operations.lock().get(&client_operation_id).copied();
            if let Some(child) = remembered {
                return shared.children[child]
                    .filter_operations(filter)
                    .await
                    .err_tip(|| {
                        format!(
                            "In PlatformRouterScheduler::filter_operations of '{}'",
                            shared.child_names[child]
                        )
                    });
            }
            // Forgotten (evicted, or added before a restart): the first child
            // that knows the operation answers.
            shared.probed_lookups.fetch_add(1, Ordering::Relaxed);
            for (child, scheduler) in shared.children.iter().enumerate() {
                let mut found = match shared
                    .bounded(
                        child,
                        "a lookup",
                        scheduler.filter_operations(filter.clone()),
                    )
                    .await
                {
                    Ok(found) => found,
                    Err(error) => {
                        debug!(
                            child = shared.child_names[child],
                            ?error,
                            "platform_router probe failed"
                        );
                        continue;
                    }
                };
                if let Some(first) = found.next().await {
                    shared.operations.lock().put(client_operation_id, child);
                    return Ok(stream::once(async move { first }).chain(found).boxed());
                }
            }
            return Ok(stream::empty().boxed());
        }
        // Not one operation: every child's matches, from each child that
        // supports the filter.
        let mut streams: Vec<BoxStream<'_, Box<dyn ActionStateResult>>> = Vec::new();
        let mut first_error = None;
        for (name, child) in shared.child_names.iter().zip(&shared.children) {
            match child.filter_operations(filter.clone()).await {
                Ok(found) => streams.push(found),
                Err(error) => {
                    debug!(
                        child = name,
                        ?error,
                        "platform_router child does not support the filter"
                    );
                    first_error.get_or_insert(error);
                }
            }
        }
        if streams.is_empty()
            && let Some(error) = first_error
        {
            return Err(error.append("In PlatformRouterScheduler::filter_operations"));
        }
        Ok(stream::iter(streams).flatten().boxed())
    }
}

/// What a wait on a placed attempt saw.
enum Event {
    /// The attempt's next state.
    State(Arc<ActionState>, Option<Box<OriginMetadata>>),
    /// The child's stream broke.
    Broken(Error),
    /// Time to ask the placer about a waiting attempt.
    Check,
}

impl Event {
    fn of(changed: Result<(Arc<ActionState>, Option<OriginMetadata>), Error>) -> Self {
        match changed {
            Ok((state, origin)) => Self::State(state, origin.map(Box::new)),
            Err(error) => Self::Broken(error),
        }
    }
}

/// A placed action's state as its client sees it: its latest attempt's, under
/// the id of its first. An attempt that ends without a result -- or that the
/// placer says will get no worker -- is placed again while retries last; the
/// placer hears how each attempt ended, an attempt nobody watches any more
/// (the last of these dropped before it ended) as `cancelled`.
struct PlacedActionStateResult {
    shared: Arc<Shared>,
    placement: Arc<Placement>,
    inner: Box<dyn ActionStateResult>,
    /// The attempt and child `inner` is.
    attempt: u32,
    child: usize,
    /// Whether the attempt was last seen waiting for a worker.
    waiting: bool,
}

impl PlacedActionStateResult {
    /// A watcher of `placement`'s attempt `attempt` on `child`, counted
    /// among the operation's watchers until it is dropped.
    fn new(
        shared: Arc<Shared>,
        placement: Arc<Placement>,
        inner: Box<dyn ActionStateResult>,
        attempt: u32,
        child: usize,
    ) -> Self {
        placement.watchers.fetch_add(1, Ordering::AcqRel);
        Self {
            shared,
            placement,
            inner,
            attempt,
            child,
            waiting: true,
        }
    }

    /// The state with the id the client knows.
    fn as_client(&self, mut state: Arc<ActionState>) -> Arc<ActionState> {
        if state.client_operation_id != self.placement.client_operation_id {
            Arc::make_mut(&mut state).client_operation_id =
                self.placement.client_operation_id.clone();
        }
        state
    }

    /// The placer told how this attempt ended, once an attempt.
    async fn report(
        &self,
        outcome: Outcome,
        result: Option<&ActionResult>,
        error: Option<&str>,
        retried: bool,
    ) {
        let first = self
            .placement
            .state
            .lock()
            .await
            .reported
            .insert(self.attempt);
        if first {
            self.shared
                .report(
                    &self.placement,
                    self.child,
                    self.attempt,
                    outcome,
                    result,
                    error,
                    retried,
                )
                .await;
        }
    }

    /// This attempt ended without a result (`why`): the action placed again,
    /// or -- where another watcher of it already did -- that attempt taken
    /// up. Err where no retry is left or nothing takes it.
    async fn retry(&mut self, why: &str) -> Result<(), Error> {
        let shared = self.shared.clone();
        let placement = self.placement.clone();
        let mut state = placement.state.lock().await;
        if state.attempt == self.attempt {
            let mut tried = state.tried.clone();
            tried.push(self.child);
            let (attempt, child, inner, child_operation_id) = shared
                .dispatch(
                    &placement,
                    self.attempt + 1,
                    &mut tried,
                    Some(why.to_string()),
                )
                .await?;
            state.attempt = attempt;
            state.child = child;
            state.child_operation_id = child_operation_id;
            state.tried = tried;
            shared
                .operations
                .lock()
                .put(placement.client_operation_id.clone(), child);
            (self.attempt, self.child, self.inner) = (attempt, child, inner);
        } else {
            let (attempt, child, child_operation_id) =
                (state.attempt, state.child, state.child_operation_id.clone());
            drop(state);
            let mut found = shared.children[child]
                .filter_operations(OperationFilter {
                    client_operation_id: Some(child_operation_id),
                    ..OperationFilter::default()
                })
                .await?;
            let inner = found.next().await.ok_or_else(|| {
                make_err!(
                    Code::NotFound,
                    "the retry of this action on '{}' is gone",
                    shared.child_names[child]
                )
            })?;
            (self.attempt, self.child, self.inner) = (attempt, child, inner);
        }
        self.waiting = true;
        Ok(())
    }

    /// The end of an attempt that has no result and no retry: its state as a
    /// completed action carrying why.
    fn failed(&self, why: &str) -> Arc<ActionState> {
        Arc::new(ActionState {
            stage: ActionStage::Completed(ActionResult {
                error: Some(make_err!(
                    Code::FailedPrecondition,
                    "This action's attempts ended without a result: {why}"
                )),
                ..ActionResult::default()
            }),
            last_transition_timestamp: SystemTime::now(),
            client_operation_id: self.placement.client_operation_id.clone(),
            action_digest: self.placement.action_info.digest(),
        })
    }

    fn retries_left(&self) -> bool {
        self.shared
            .placer
            .as_ref()
            .is_some_and(|placer| self.attempt < placer.max_retries)
    }
}

/// The last watcher of an operation gone (Bazel cancelled the step, its
/// client disconnected, a lookup's watcher was the last): the latest attempt,
/// unless its end was already told, is told to the placer as `cancelled`, so
/// the placer lets its reservation go. Its child keeps the attempt; a later
/// lookup watches it again, its end then untold (told once an attempt).
impl Drop for PlacedActionStateResult {
    fn drop(&mut self) {
        if self.placement.watchers.fetch_sub(1, Ordering::AcqRel) != 1 {
            return;
        }
        // Outside a runtime (the server shutting down) nothing is told.
        if tokio::runtime::Handle::try_current().is_err() {
            return;
        }
        let shared = self.shared.clone();
        let placement = self.placement.clone();
        background_spawn!("platform_router_watchers_gone", async move {
            let (attempt, child) = {
                let mut state = placement.state.lock().await;
                let latest = state.attempt;
                // A watcher came back while this waited for the lock.
                if placement.watchers.load(Ordering::Acquire) != 0 || !state.reported.insert(latest)
                {
                    return;
                }
                (state.attempt, state.child)
            };
            debug!(
                child = shared.child_names[child],
                attempt,
                digest = %placement.action_info.digest(),
                "platform_router: a placed action's last watcher went before it ended"
            );
            shared
                .report(
                    &placement,
                    child,
                    attempt,
                    Outcome::Cancelled,
                    None,
                    Some("the operation's last watcher went before the attempt ended (cancelled or its client gone)"),
                    false,
                )
                .await;
        });
    }
}

#[async_trait]
impl ActionStateResult for PlacedActionStateResult {
    async fn as_state(&self) -> Result<(Arc<ActionState>, Option<OriginMetadata>), Error> {
        let (state, origin) = self.inner.as_state().await?;
        Ok((self.as_client(state), origin))
    }

    async fn changed(&mut self) -> Result<(Arc<ActionState>, Option<OriginMetadata>), Error> {
        loop {
            let check = self
                .shared
                .placer
                .as_ref()
                .map_or(Duration::from_secs(15), |placer| placer.check_interval);
            let event = if self.waiting {
                tokio::select! {
                    changed = self.inner.changed() => Event::of(changed),
                    () = tokio::time::sleep(check) => Event::Check,
                }
            } else {
                Event::of(self.inner.changed().await)
            };
            match event {
                Event::Check => {
                    let Some(fault) = self
                        .shared
                        .check(&self.placement, self.child, self.attempt)
                        .await
                    else {
                        continue;
                    };
                    let retry = self.retries_left();
                    self.report(Outcome::Fault, None, Some(&fault), retry).await;
                    if retry && self.retry(&fault).await.is_ok() {
                        continue;
                    }
                    return Ok((self.failed(&fault), None));
                }
                Event::Broken(error) => {
                    // The child's stream broke: no result, like a lost worker.
                    let why = error.message_string();
                    let retry = self.retries_left();
                    self.report(Outcome::Fault, None, Some(&why), retry).await;
                    if retry && self.retry(&why).await.is_ok() {
                        continue;
                    }
                    return Err(error.append("In PlacedActionStateResult::changed"));
                }
                Event::State(state, origin) => {
                    self.waiting = matches!(
                        state.stage,
                        ActionStage::Unknown | ActionStage::CacheCheck | ActionStage::Queued
                    );
                    if let Some(outcome) = Outcome::of(&state.stage) {
                        let result = match &state.stage {
                            ActionStage::Completed(result) => Some(result),
                            _ => None,
                        };
                        let retry = outcome == Outcome::Fault && self.retries_left();
                        self.report(outcome, result, None, retry).await;
                        if retry {
                            let why = result
                                .and_then(|result| result.error.as_ref())
                                .map_or_else(String::new, Error::message_string);
                            match self.retry(&why).await {
                                Ok(()) => continue,
                                Err(error) => {
                                    warn!(
                                        ?error,
                                        "platform_router could not place an action again"
                                    );
                                }
                            }
                        }
                    }
                    return Ok((self.as_client(state), origin.map(|origin| *origin)));
                }
            }
        }
    }

    async fn as_action_info(&self) -> Result<(Arc<ActionInfo>, Option<OriginMetadata>), Error> {
        self.inner.as_action_info().await
    }
}

#[async_trait]
impl KnownPlatformPropertyProvider for PlatformRouterScheduler {
    async fn get_known_properties(&self, instance_name: &str) -> Result<Vec<String>, Error> {
        self.inner_get_known_properties(instance_name).await
    }
}

#[async_trait]
impl ClientStateManager for PlatformRouterScheduler {
    async fn add_action(
        &self,
        client_operation_id: OperationId,
        action_info: Arc<ActionInfo>,
    ) -> Result<Box<dyn ActionStateResult>, Error> {
        self.inner_add_action(client_operation_id, action_info)
            .await
    }

    async fn filter_operations<'a>(
        &'a self,
        filter: OperationFilter,
    ) -> Result<ActionStateResultStream<'a>, Error> {
        self.inner_filter_operations(filter).await
    }
}

impl RootMetricsComponent for PlatformRouterScheduler {}
