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

use core::sync::atomic::{AtomicUsize, Ordering};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

mod utils {
    pub(crate) mod scheduler_utils;
}

use async_trait::async_trait;
use futures::{StreamExt, join};
use nativelink_config::schedulers::{
    PlacerSpec, PlatformRoute, PlatformRouteValue, PlatformRouterSpec, SchedulerSpec, SimpleSpec,
};
use nativelink_error::{Code, Error, make_err};
use nativelink_macro::nativelink_test;
use nativelink_metric::{MetricsComponent, RootMetricsComponent};
use nativelink_proto::build::bazel::remote::execution::v2::RequestMetadata;
use nativelink_scheduler::default_scheduler_factory::{
    referenced_schedulers, scheduler_factory_with_schedulers,
};
use nativelink_scheduler::known_platform_property_provider::KnownPlatformPropertyProvider;
use nativelink_scheduler::mock_scheduler::MockActionScheduler;
use nativelink_scheduler::platform_router_scheduler::PlatformRouterScheduler;
use nativelink_store::store_manager::StoreManager;
use nativelink_util::action_messages::{
    ActionInfo, ActionResult, ActionStage, ActionState, ExecutionMetadata, OperationId,
};
use nativelink_util::background_spawn;
use nativelink_util::common::DigestInfo;
use nativelink_util::operation_state_manager::{
    ActionStateResult, ActionStateResultStream, ClientStateManager, OperationFilter,
};
use nativelink_util::origin_event::{BAZEL_METADATA_KEY, request_metadata_to_baggage};
use nativelink_util::telemetry::ClientHeaders;
use parking_lot::Mutex;
use pretty_assertions::assert_eq;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::watch;
use utils::scheduler_utils::{TokioWatchActionStateResult, make_base_action_info};

/// A child scheduler that records what it is asked and answers at once: an
/// action gets a queued state under the child's own operation id, and a
/// lookup finds exactly the operations this child took.
#[derive(MetricsComponent, Debug)]
struct RecordingScheduler {
    name: &'static str,
    known_properties: Vec<String>,
    added: Mutex<Vec<(OperationId, ActionInfo)>>,
    filters: Mutex<Vec<OperationFilter>>,
    taken: Mutex<HashMap<OperationId, Arc<ActionInfo>>>,
    keep_alive: Mutex<Vec<watch::Sender<Arc<ActionState>>>>,
}

impl RecordingScheduler {
    fn new(name: &'static str, known_properties: &[&str]) -> Arc<Self> {
        Arc::new(Self {
            name,
            known_properties: known_properties.iter().map(ToString::to_string).collect(),
            added: Mutex::new(Vec::new()),
            filters: Mutex::new(Vec::new()),
            taken: Mutex::new(HashMap::new()),
            keep_alive: Mutex::new(Vec::new()),
        })
    }

    fn result_for(
        &self,
        operation_id: OperationId,
        action_info: Arc<ActionInfo>,
    ) -> Box<dyn ActionStateResult> {
        let (tx, rx) = watch::channel(Arc::new(ActionState {
            client_operation_id: operation_id.clone(),
            stage: ActionStage::Queued,
            action_digest: action_info.unique_qualifier.digest(),
            last_transition_timestamp: SystemTime::now(),
        }));
        self.keep_alive.lock().push(tx);
        Box::new(TokioWatchActionStateResult::new(
            operation_id,
            action_info,
            rx,
        ))
    }

    fn added_count(&self) -> usize {
        self.added.lock().len()
    }

    fn filter_count(&self) -> usize {
        self.filters.lock().len()
    }

    /// The `index`th action this child took moves to `stage`.
    fn send(&self, index: usize, stage: ActionStage) {
        self.keep_alive.lock()[index].send_modify(|state| Arc::make_mut(state).stage = stage);
    }
}

#[async_trait]
impl KnownPlatformPropertyProvider for RecordingScheduler {
    async fn get_known_properties(&self, _instance_name: &str) -> Result<Vec<String>, Error> {
        Ok(self.known_properties.clone())
    }
}

#[async_trait]
impl ClientStateManager for RecordingScheduler {
    async fn add_action(
        &self,
        client_operation_id: OperationId,
        action_info: Arc<ActionInfo>,
    ) -> Result<Box<dyn ActionStateResult>, Error> {
        self.added
            .lock()
            .push((client_operation_id, action_info.as_ref().clone()));
        // Each child names its own operations, as a grpc child takes the
        // upstream's name.
        let operation_id = OperationId::String(format!("{}-{}", self.name, self.added_count()));
        self.taken
            .lock()
            .insert(operation_id.clone(), action_info.clone());
        Ok(self.result_for(operation_id, action_info))
    }

    async fn filter_operations<'a>(
        &'a self,
        filter: OperationFilter,
    ) -> Result<ActionStateResultStream<'a>, Error> {
        self.filters.lock().push(filter.clone());
        let found = filter.client_operation_id.and_then(|operation_id| {
            let action_info = self.taken.lock().get(&operation_id).cloned()?;
            Some(self.result_for(operation_id, action_info))
        });
        Ok(futures::stream::iter(found).boxed())
    }
}

impl RootMetricsComponent for RecordingScheduler {}

/// A child that never answers: a grpc upstream that cannot connect waits for
/// a connection for ever.
#[derive(MetricsComponent, Debug)]
struct SilentScheduler {
    #[expect(
        dead_code,
        reason = "MetricsComponent derives over a struct of named fields only"
    )]
    name: &'static str,
}

#[async_trait]
impl KnownPlatformPropertyProvider for SilentScheduler {
    async fn get_known_properties(&self, _instance_name: &str) -> Result<Vec<String>, Error> {
        futures::future::pending().await
    }
}

#[async_trait]
impl ClientStateManager for SilentScheduler {
    async fn add_action(
        &self,
        _client_operation_id: OperationId,
        _action_info: Arc<ActionInfo>,
    ) -> Result<Box<dyn ActionStateResult>, Error> {
        futures::future::pending().await
    }

    async fn filter_operations<'a>(
        &'a self,
        _filter: OperationFilter,
    ) -> Result<ActionStateResultStream<'a>, Error> {
        futures::future::pending().await
    }
}

impl RootMetricsComponent for SilentScheduler {}

fn route(properties: &[(&str, PlatformRouteValue)], scheduler: &str) -> PlatformRoute {
    PlatformRoute {
        platform_properties: properties
            .iter()
            .map(|(name, value)| ((*name).to_string(), value.clone()))
            .collect(),
        scheduler: scheduler.to_string(),
        place: Vec::new(),
    }
}

fn one(value: &str) -> PlatformRouteValue {
    PlatformRouteValue::One(value.to_string())
}

fn spec(routes: Vec<PlatformRoute>, default_scheduler: Option<&str>) -> PlatformRouterSpec {
    PlatformRouterSpec {
        routes,
        default_scheduler: default_scheduler.map(ToString::to_string),
        max_tracked_operations: 100,
        child_timeout_s: 0,
        placer: None,
        reach: None,
    }
}

fn children(
    list: &[&Arc<RecordingScheduler>],
) -> HashMap<String, Arc<dyn KnownPlatformPropertyProvider>> {
    list.iter()
        .map(|child| {
            let scheduler: Arc<dyn KnownPlatformPropertyProvider> = (*child).clone();
            (child.name.to_string(), scheduler)
        })
        .collect()
}

fn action_with(properties: &[(&str, &str)]) -> Arc<ActionInfo> {
    let mut action_info = make_base_action_info(UNIX_EPOCH, DigestInfo::zero_digest())
        .as_ref()
        .clone();
    for (name, value) in properties {
        action_info
            .platform_properties
            .insert((*name).to_string(), (*value).to_string());
    }
    Arc::new(action_info)
}

async fn operation_id_of(result: &dyn ActionStateResult) -> OperationId {
    result
        .as_state()
        .await
        .unwrap()
        .0
        .client_operation_id
        .clone()
}

#[nativelink_test]
async fn add_action_goes_to_the_matching_route() -> Result<(), Error> {
    let gpu = RecordingScheduler::new("GPU", &[]);
    let cloud = RecordingScheduler::new("CLOUD", &[]);
    let router = PlatformRouterScheduler::new(
        &spec(vec![route(&[("gpu", one("sm_86"))], "GPU")], Some("CLOUD")),
        &children(&[&gpu, &cloud]),
    )?;
    let action_info = action_with(&[("gpu", "sm_86"), ("OSFamily", "Linux")]);
    let client_operation_id = OperationId::default();
    let result = router
        .add_action(client_operation_id.clone(), action_info.clone())
        .await?;
    assert_eq!(gpu.added_count(), 1);
    assert_eq!(cloud.added_count(), 0);
    // The child receives the client's operation id and the action's platform
    // properties unchanged.
    let (passed_operation_id, passed_action_info) = gpu.added.lock()[0].clone();
    assert_eq!(passed_operation_id, client_operation_id);
    assert_eq!(
        passed_action_info.platform_properties,
        action_info.platform_properties
    );
    assert_eq!(
        operation_id_of(result.as_ref()).await,
        OperationId::String("GPU-1".into())
    );
    Ok(())
}

#[nativelink_test]
async fn add_action_matches_any_value_of_a_set_and_every_listed_property() -> Result<(), Error> {
    let big = RecordingScheduler::new("BIG", &[]);
    let cloud = RecordingScheduler::new("CLOUD", &[]);
    let router = PlatformRouterScheduler::new(
        &spec(
            vec![route(
                &[
                    (
                        "gpu",
                        PlatformRouteValue::AnyOf(vec!["sm_90".into(), "sm_100".into()]),
                    ),
                    ("OSFamily", one("Linux")),
                ],
                "BIG",
            )],
            Some("CLOUD"),
        ),
        &children(&[&big, &cloud]),
    )?;
    router
        .add_action(
            OperationId::default(),
            action_with(&[("gpu", "sm_100"), ("OSFamily", "Linux")]),
        )
        .await?;
    // In the set, but the other listed property differs: no match.
    router
        .add_action(
            OperationId::default(),
            action_with(&[("gpu", "sm_90"), ("OSFamily", "Windows")]),
        )
        .await?;
    // A listed property absent from the action: no match.
    router
        .add_action(OperationId::default(), action_with(&[("gpu", "sm_90")]))
        .await?;
    assert_eq!(big.added_count(), 1);
    assert_eq!(cloud.added_count(), 2);
    Ok(())
}

#[nativelink_test]
async fn add_action_takes_the_first_matching_route() -> Result<(), Error> {
    let first = RecordingScheduler::new("FIRST", &[]);
    let second = RecordingScheduler::new("SECOND", &[]);
    let router = PlatformRouterScheduler::new(
        &spec(
            vec![
                route(&[("gpu", one("sm_86"))], "FIRST"),
                route(&[], "SECOND"),
            ],
            None,
        ),
        &children(&[&first, &second]),
    )?;
    router
        .add_action(OperationId::default(), action_with(&[("gpu", "sm_86")]))
        .await?;
    // An empty match takes every action the routes before it left.
    router
        .add_action(OperationId::default(), action_with(&[("gpu", "sm_75")]))
        .await?;
    assert_eq!(first.added_count(), 1);
    assert_eq!(second.added_count(), 1);
    Ok(())
}

#[nativelink_test]
async fn add_action_without_a_match_goes_to_the_default() -> Result<(), Error> {
    let gpu = RecordingScheduler::new("GPU", &[]);
    let cloud = RecordingScheduler::new("CLOUD", &[]);
    let router = PlatformRouterScheduler::new(
        &spec(vec![route(&[("gpu", one("sm_86"))], "GPU")], Some("CLOUD")),
        &children(&[&gpu, &cloud]),
    )?;
    router
        .add_action(OperationId::default(), action_with(&[("gpu", "sm_90")]))
        .await?;
    router
        .add_action(OperationId::default(), action_with(&[]))
        .await?;
    assert_eq!(gpu.added_count(), 0);
    assert_eq!(cloud.added_count(), 2);
    Ok(())
}

#[nativelink_test]
async fn add_action_without_a_match_or_default_is_refused_clearly() -> Result<(), Error> {
    let gpu = RecordingScheduler::new("GPU", &[]);
    let router = PlatformRouterScheduler::new(
        &spec(vec![route(&[("gpu", one("sm_86"))], "GPU")], None),
        &children(&[&gpu]),
    )?;
    let Err(error) = router
        .add_action(
            OperationId::default(),
            action_with(&[("gpu", "sm_90"), ("OSFamily", "Linux")]),
        )
        .await
    else {
        panic!("an action no route matches was accepted without a default");
    };
    assert_eq!(error.code, Code::InvalidArgument);
    let message = error.message_string();
    assert!(
        message.contains("No platform_router route matches"),
        "{message}"
    );
    // The message names the action's properties and the routes it missed.
    assert!(message.contains(r#""gpu": "sm_90""#), "{message}");
    assert!(message.contains("GPU"), "{message}");
    assert_eq!(gpu.added_count(), 0);
    Ok(())
}

#[nativelink_test]
async fn filter_operations_goes_to_the_child_that_took_the_operation() -> Result<(), Error> {
    let gpu = RecordingScheduler::new("GPU", &[]);
    let cloud = RecordingScheduler::new("CLOUD", &[]);
    let router = PlatformRouterScheduler::new(
        &spec(vec![route(&[("gpu", one("sm_86"))], "GPU")], Some("CLOUD")),
        &children(&[&gpu, &cloud]),
    )?;
    let gpu_result = router
        .add_action(OperationId::default(), action_with(&[("gpu", "sm_86")]))
        .await?;
    let cloud_result = router
        .add_action(OperationId::default(), action_with(&[]))
        .await?;
    let gpu_operation = operation_id_of(gpu_result.as_ref()).await;
    let cloud_operation = operation_id_of(cloud_result.as_ref()).await;

    for (operation, owner, other) in [
        (&gpu_operation, &gpu, &cloud),
        (&cloud_operation, &cloud, &gpu),
    ] {
        let (owner_before, other_before) = (owner.filter_count(), other.filter_count());
        let found: Vec<_> = router
            .filter_operations(OperationFilter {
                client_operation_id: Some(operation.clone()),
                ..Default::default()
            })
            .await?
            .collect()
            .await;
        assert_eq!(found.len(), 1);
        assert_eq!(operation_id_of(found[0].as_ref()).await, *operation);
        assert_eq!(owner.filter_count(), owner_before + 1);
        assert_eq!(
            other.filter_count(),
            other_before,
            "the other child was asked"
        );
    }
    Ok(())
}

#[nativelink_test]
async fn filter_operations_asks_each_child_for_a_forgotten_operation() -> Result<(), Error> {
    let gpu = RecordingScheduler::new("GPU", &[]);
    let cloud = RecordingScheduler::new("CLOUD", &[]);
    let mut router_spec = spec(vec![route(&[("gpu", one("sm_86"))], "GPU")], Some("CLOUD"));
    // One remembered operation: the second add evicts the first.
    router_spec.max_tracked_operations = 1;
    let router = PlatformRouterScheduler::new(&router_spec, &children(&[&gpu, &cloud]))?;
    let cloud_result = router
        .add_action(OperationId::default(), action_with(&[]))
        .await?;
    router
        .add_action(OperationId::default(), action_with(&[("gpu", "sm_86")]))
        .await?;
    let cloud_operation = operation_id_of(cloud_result.as_ref()).await;

    let lookup = || async {
        router
            .filter_operations(OperationFilter {
                client_operation_id: Some(cloud_operation.clone()),
                ..Default::default()
            })
            .await
            .unwrap()
            .collect::<Vec<_>>()
            .await
    };
    // Forgotten: the GPU child (first in order) is asked and does not know
    // it, the CLOUD child answers.
    let found = lookup().await;
    assert_eq!(found.len(), 1);
    assert_eq!(operation_id_of(found[0].as_ref()).await, cloud_operation);
    assert_eq!((gpu.filter_count(), cloud.filter_count()), (1, 1));
    // Remembered again: only the owner is asked.
    let found = lookup().await;
    assert_eq!(found.len(), 1);
    assert_eq!((gpu.filter_count(), cloud.filter_count()), (1, 2));

    // An operation no child knows: an empty answer, not an error.
    let unknown: Vec<_> = router
        .filter_operations(OperationFilter {
            client_operation_id: Some(OperationId::String("nobody".into())),
            ..Default::default()
        })
        .await?
        .collect()
        .await;
    assert!(unknown.is_empty());
    Ok(())
}

#[nativelink_test]
async fn filter_operations_without_an_operation_id_asks_every_child() -> Result<(), Error> {
    let gpu = RecordingScheduler::new("GPU", &[]);
    let cloud = RecordingScheduler::new("CLOUD", &[]);
    let router = PlatformRouterScheduler::new(
        &spec(vec![route(&[("gpu", one("sm_86"))], "GPU")], Some("CLOUD")),
        &children(&[&gpu, &cloud]),
    )?;
    let found: Vec<_> = router
        .filter_operations(OperationFilter::default())
        .await?
        .collect()
        .await;
    // Neither child took an operation, and each was asked once.
    assert!(found.is_empty());
    assert_eq!((gpu.filter_count(), cloud.filter_count()), (1, 1));
    Ok(())
}

#[nativelink_test]
async fn known_properties_are_every_child_s_and_the_routes() -> Result<(), Error> {
    let gpu = RecordingScheduler::new("GPU", &["gpu_count", "container-image"]);
    let cloud = RecordingScheduler::new("CLOUD", &["OSFamily", "container-image"]);
    let router = PlatformRouterScheduler::new(
        &spec(vec![route(&[("gpu", one("sm_86"))], "GPU")], Some("CLOUD")),
        &children(&[&gpu, &cloud]),
    )?;
    assert_eq!(
        router.get_known_properties("instance").await?,
        vec![
            "OSFamily".to_string(),
            "container-image".to_string(),
            "gpu".to_string(),
            "gpu_count".to_string(),
        ]
    );
    Ok(())
}

#[nativelink_test]
async fn add_action_passes_the_child_s_answer_through() -> Result<(), Error> {
    // With the upstream's mock scheduler as the child: the router hands the
    // child's result back unchanged.
    let mock = Arc::new(MockActionScheduler::new());
    let mock_child: Arc<dyn KnownPlatformPropertyProvider> = mock.clone();
    let router = PlatformRouterScheduler::new(
        &spec(Vec::new(), Some("MOCK")),
        &HashMap::from([("MOCK".to_string(), mock_child)]),
    )?;
    let action_info = action_with(&[("gpu", "sm_86")]);
    let (_tx, rx) = watch::channel(Arc::new(ActionState {
        client_operation_id: OperationId::default(),
        stage: ActionStage::Executing,
        action_digest: action_info.unique_qualifier.digest(),
        last_transition_timestamp: SystemTime::now(),
    }));
    let upstream_operation = OperationId::String("upstream/operations/1".into());
    let (result, (_, passed_action_info)) = join!(
        router.add_action(OperationId::default(), action_info.clone()),
        mock.expect_add_action(Ok(Box::new(TokioWatchActionStateResult::new(
            upstream_operation.clone(),
            action_info.clone(),
            rx,
        )))),
    );
    let (state, _) = result?.as_state().await?;
    assert_eq!(state.client_operation_id, upstream_operation);
    assert_eq!(state.stage, ActionStage::Executing);
    assert_eq!(
        passed_action_info.platform_properties,
        action_info.platform_properties
    );
    Ok(())
}

#[nativelink_test]
async fn construction_refuses_an_unknown_child() -> Result<(), Error> {
    let gpu = RecordingScheduler::new("GPU", &[]);
    let Err(error) = PlatformRouterScheduler::new(
        &spec(
            vec![route(&[("gpu", one("sm_86"))], "GPU")],
            Some("MISSING"),
        ),
        &children(&[&gpu]),
    ) else {
        panic!("a router naming an undefined scheduler was built");
    };
    assert_eq!(error.code, Code::InvalidArgument);
    assert!(error.message_string().contains("'MISSING'"));
    Ok(())
}

#[nativelink_test]
async fn factory_builds_a_router_over_named_schedulers() -> Result<(), Error> {
    let router_spec = SchedulerSpec::PlatformRouter(spec(
        vec![route(&[("gpu", one("sm_86"))], "GPU")],
        Some("CLOUD"),
    ));
    assert_eq!(referenced_schedulers(&router_spec), vec!["GPU", "CLOUD"]);
    // Nested specs report the names their router uses.
    let nested =
        SchedulerSpec::PropertyModifier(nativelink_config::schedulers::PropertyModifierSpec {
            modifications: Vec::new(),
            scheduler: Box::new(SchedulerSpec::PlatformRouter(spec(Vec::new(), Some("X")))),
        });
    assert_eq!(referenced_schedulers(&nested), vec!["X"]);
    assert!(referenced_schedulers(&SchedulerSpec::Simple(SimpleSpec::default())).is_empty());

    let gpu = RecordingScheduler::new("GPU", &[]);
    let cloud = RecordingScheduler::new("CLOUD", &[]);
    let store_manager = StoreManager::new();
    let (action_scheduler, worker_scheduler, _) = scheduler_factory_with_schedulers(
        &router_spec,
        &store_manager,
        None,
        &children(&[&gpu, &cloud]),
    )
    .await?;
    // The router serves no workers itself: its children do, by their names.
    assert!(worker_scheduler.is_none());
    action_scheduler
        .expect("the router is an action scheduler")
        .add_action(OperationId::default(), action_with(&[("gpu", "sm_86")]))
        .await?;
    assert_eq!((gpu.added_count(), cloud.added_count()), (1, 0));
    Ok(())
}

#[nativelink_test]
async fn a_silent_child_is_skipped_for_its_properties_and_refuses_its_actions() -> Result<(), Error>
{
    // The default child (a grpc upstream that is down) never answers; the
    // route's child does. Past child_timeout_s the router lists the others'
    // properties, refuses an action for the silent child with Unavailable, and
    // a probe for a forgotten operation moves past it.
    let gpu = RecordingScheduler::new("GPU", &["gpu_count"]);
    let silent: Arc<dyn KnownPlatformPropertyProvider> = Arc::new(SilentScheduler { name: "BB" });
    let gpu_child: Arc<dyn KnownPlatformPropertyProvider> = gpu.clone();
    let mut timed = spec(vec![route(&[("gpu", one("sm_86"))], "GPU")], Some("BB"));
    timed.child_timeout_s = 1;
    let router = PlatformRouterScheduler::new(
        &timed,
        &HashMap::from([("GPU".to_string(), gpu_child), ("BB".to_string(), silent)]),
    )?;
    assert_eq!(
        router.get_known_properties("instance").await?,
        vec!["gpu".to_string(), "gpu_count".to_string()]
    );
    let refused = router
        .add_action(
            OperationId::default(),
            action_with(&[("OSFamily", "Linux")]),
        )
        .await
        .err()
        .expect("an action for the silent child is refused");
    assert_eq!(refused.code, Code::Unavailable);
    assert!(
        refused
            .messages
            .iter()
            .any(|m| m.contains("'BB'") && m.contains("child_timeout_s")),
        "{refused:?}"
    );
    // The answering child still takes its actions.
    router
        .add_action(OperationId::default(), action_with(&[("gpu", "sm_86")]))
        .await?;
    assert_eq!(gpu.added_count(), 1);
    // An operation no child remembers: the probe asks the GPU child, then the
    // silent one, and ends empty past the timeout instead of waiting for ever.
    let found: Vec<_> = router
        .filter_operations(OperationFilter {
            client_operation_id: Some(OperationId::String("nobody-1".into())),
            ..Default::default()
        })
        .await?
        .collect()
        .await;
    assert!(found.is_empty());
    assert_eq!(gpu.filter_count(), 1);
    Ok(())
}

// -- placement ------------------------------------------------------------------------------------------------------

/// A placer on a Unix socket that answers each request by `answer` and keeps
/// every request it was sent.
struct FakePlacer {
    socket: String,
    requests: Arc<Mutex<Vec<Value>>>,
}

impl FakePlacer {
    fn start(answer: impl Fn(&Value, usize) -> Value + Send + Sync + 'static) -> Self {
        static NEXT: AtomicUsize = AtomicUsize::new(0);
        let socket = std::env::temp_dir().join(format!(
            "nl-placer-{}-{}.sock",
            std::process::id(),
            NEXT.fetch_add(1, Ordering::Relaxed)
        ));
        Self::start_at(&socket, answer)
    }

    /// A placer on `socket` (a stale file there is replaced).
    fn start_at(
        socket: &std::path::Path,
        answer: impl Fn(&Value, usize) -> Value + Send + Sync + 'static,
    ) -> Self {
        drop(std::fs::remove_file(socket));
        let listener = tokio::net::UnixListener::bind(socket).unwrap();
        let requests: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let kept = requests.clone();
        background_spawn!("placement_test_1", async move {
            loop {
                let (stream, _) = listener.accept().await.unwrap();
                let (read, mut write) = stream.into_split();
                let mut line = String::new();
                BufReader::new(read).read_line(&mut line).await.unwrap();
                let request: Value = serde_json::from_str(&line).unwrap();
                let places = {
                    let mut all = kept.lock();
                    all.push(request.clone());
                    all.iter().filter(|r| r["op"] == "place").count()
                };
                let mut reply = serde_json::to_vec(&answer(&request, places)).unwrap();
                reply.push(b'\n');
                write.write_all(&reply).await.unwrap();
            }
        });
        Self {
            socket: socket.to_string_lossy().into_owned(),
            requests,
        }
    }

    fn of(&self, op: &str) -> Vec<Value> {
        self.requests
            .lock()
            .iter()
            .filter(|r| r["op"] == op)
            .cloned()
            .collect()
    }
}

fn placed_spec(placer: &str, place: &[&str], max_retries: u32) -> PlatformRouterSpec {
    PlatformRouterSpec {
        routes: vec![PlatformRoute {
            platform_properties: HashMap::from([("gpu_arch".to_string(), one("sm_90a"))]),
            scheduler: String::new(),
            place: place.iter().map(ToString::to_string).collect(),
        }],
        default_scheduler: Some("CLOUD".to_string()),
        max_tracked_operations: 100,
        child_timeout_s: 0,
        placer: Some(PlacerSpec {
            socket: placer.to_string(),
            timeout_s: 5,
            max_retries,
            check_interval_s: 1,
            headers: vec!["X-Fsla-Time-Value".to_string()],
        }),
        reach: None,
    }
}

fn completed(exit_code: i32, error: Option<Error>) -> ActionStage {
    let at = UNIX_EPOCH + std::time::Duration::from_secs(1000);
    ActionStage::Completed(ActionResult {
        exit_code,
        error,
        execution_metadata: ExecutionMetadata {
            worker: "box".to_string(),
            queued_timestamp: at - std::time::Duration::from_secs(4),
            worker_start_timestamp: at,
            input_fetch_start_timestamp: at,
            input_fetch_completed_timestamp: at + std::time::Duration::from_millis(1_500),
            execution_start_timestamp: at + std::time::Duration::from_millis(1_500),
            execution_completed_timestamp: at + std::time::Duration::from_millis(11_500),
            worker_completed_timestamp: at + std::time::Duration::from_millis(12_500),
            ..ExecutionMetadata::default()
        },
        ..ActionResult::default()
    })
}

fn lost() -> ActionStage {
    completed(
        -1,
        Some(make_err!(
            Code::FailedPrecondition,
            "The worker running this action was lost"
        )),
    )
}

/// The placer chooses among a placed route's schedulers; the action goes to
/// its choice with its properties, and the placer is told the candidates, the
/// step (its command's digest) and its timeout.
#[nativelink_test]
async fn a_placed_route_sends_an_action_where_the_placer_chooses() -> Result<(), Error> {
    let modal = RecordingScheduler::new("MODAL", &[]);
    let nebius = RecordingScheduler::new("NEBIUS", &[]);
    let cloud = RecordingScheduler::new("CLOUD", &[]);
    let placer = FakePlacer::start(|_, _| json!({"scheduler": "NEBIUS"}));
    let router = PlatformRouterScheduler::new(
        &placed_spec(&placer.socket, &["MODAL", "NEBIUS"], 2),
        &children(&[&modal, &nebius, &cloud]),
    )?;
    let result = router
        .add_action(
            OperationId::default(),
            action_with(&[("gpu_arch", "sm_90a")]),
        )
        .await?;
    assert_eq!(
        (
            modal.added_count(),
            nebius.added_count(),
            cloud.added_count()
        ),
        (0, 1, 0)
    );
    assert_eq!(
        operation_id_of(result.as_ref()).await,
        OperationId::String("NEBIUS-1".into())
    );
    let place = &placer.of("place")[0];
    assert_eq!(place["candidates"], json!(["MODAL", "NEBIUS"]));
    assert_eq!(place["attempt"], json!(0));
    assert_eq!(place["tried"], json!([]));
    assert_eq!(place["properties"], json!({"gpu_arch": "sm_90a"}));
    assert!(place["timeout_s"].as_f64().is_some());
    assert!(
        place["command_digest"]
            .as_str()
            .is_some_and(|d| !d.is_empty())
    );
    // An action no placed route takes goes by the routes as before, unasked.
    router
        .add_action(
            OperationId::default(),
            action_with(&[("OSFamily", "Linux")]),
        )
        .await?;
    assert_eq!(cloud.added_count(), 1);
    assert_eq!(placer.of("place").len(), 1);
    Ok(())
}

/// Nothing takes the action: the placer's refusal, each provider's reason in
/// its words, fails it with `FailedPrecondition`, and no child is asked.
#[nativelink_test]
async fn the_placer_s_refusal_fails_the_action_naming_its_reasons() -> Result<(), Error> {
    let modal = RecordingScheduler::new("MODAL", &[]);
    let cloud = RecordingScheduler::new("CLOUD", &[]);
    let placer =
        FakePlacer::start(|_, _| json!({"refused": "modal: its month's budget $30.00 is spent"}));
    let router = PlatformRouterScheduler::new(
        &placed_spec(&placer.socket, &["MODAL"], 2),
        &children(&[&modal, &cloud]),
    )?;
    let Err(error) = router
        .add_action(
            OperationId::default(),
            action_with(&[("gpu_arch", "sm_90a")]),
        )
        .await
    else {
        panic!("a refused action was accepted");
    };
    assert_eq!(error.code, Code::FailedPrecondition);
    assert!(
        error
            .message_string()
            .contains("its month's budget $30.00 is spent"),
        "{error:?}"
    );
    assert_eq!(modal.added_count(), 0);
    Ok(())
}

/// A placer that cannot be reached places nothing: `Unavailable`, no child
/// asked (no box is started or charged without its word).
#[nativelink_test]
async fn an_unreachable_placer_places_nothing() -> Result<(), Error> {
    let modal = RecordingScheduler::new("MODAL", &[]);
    let cloud = RecordingScheduler::new("CLOUD", &[]);
    let router = PlatformRouterScheduler::new(
        &placed_spec("/nonexistent/placer.sock", &["MODAL"], 2),
        &children(&[&modal, &cloud]),
    )?;
    let Err(error) = router
        .add_action(
            OperationId::default(),
            action_with(&[("gpu_arch", "sm_90a")]),
        )
        .await
    else {
        panic!("an action was placed with no placer");
    };
    assert_eq!(error.code, Code::Unavailable);
    assert_eq!(modal.added_count(), 0);
    Ok(())
}

/// An attempt that ends without a result (its worker lost) is placed again,
/// the placer told what was tried and why; the client sees the retry's result
/// under the operation id it already holds, and the placer hears both ends.
#[nativelink_test]
async fn a_lost_attempt_is_placed_again_and_the_client_keeps_its_operation() -> Result<(), Error> {
    let modal = RecordingScheduler::new("MODAL", &[]);
    let nebius = RecordingScheduler::new("NEBIUS", &[]);
    let cloud = RecordingScheduler::new("CLOUD", &[]);
    let placer = FakePlacer::start(|request, places| {
        if request["op"] == "place" {
            json!({"scheduler": if places == 1 { "MODAL" } else { "NEBIUS" }})
        } else {
            json!({})
        }
    });
    let router = PlatformRouterScheduler::new(
        &placed_spec(&placer.socket, &["MODAL", "NEBIUS"], 2),
        &children(&[&modal, &nebius, &cloud]),
    )?;
    let mut result = router
        .add_action(
            OperationId::default(),
            action_with(&[("gpu_arch", "sm_90a")]),
        )
        .await?;
    let first = operation_id_of(result.as_ref()).await;
    modal.send(0, lost());
    let next = background_spawn!("placement_test_2", async move {
        let state = result.changed().await;
        (result, state)
    });
    while nebius.added_count() == 0 {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    nebius.send(0, completed(0, None));
    let (result, state) = next.await.unwrap();
    let (state, _) = state?;
    assert!(
        matches!(&state.stage, ActionStage::Completed(r) if r.exit_code == 0 && r.error.is_none())
    );
    assert_eq!(state.client_operation_id, first);
    assert_eq!(operation_id_of(result.as_ref()).await, first);
    let places = placer.of("place");
    assert_eq!(places.len(), 2);
    assert_eq!(places[1]["attempt"], json!(1));
    assert_eq!(places[1]["tried"], json!(["MODAL"]));
    assert!(places[1]["why"].as_str().unwrap().contains("was lost"));
    let done = placer.of("done");
    assert_eq!(done.len(), 2);
    assert_eq!(
        (
            &done[0]["scheduler"],
            &done[0]["outcome"],
            &done[0]["retried"]
        ),
        (&json!("MODAL"), &json!("fault"), &json!(true))
    );
    assert_eq!(
        (
            &done[1]["scheduler"],
            &done[1]["outcome"],
            &done[1]["exit_code"]
        ),
        (&json!("NEBIUS"), &json!("result"), &json!(0))
    );
    assert_eq!(done[1]["duration_s"], json!(12.5));
    // The command's own run and its staging, and when the step was queued and
    // its worker began it (a box's first step: its cold start's end).
    assert_eq!(done[1]["run_s"], json!(10.0));
    assert_eq!(done[1]["staging_s"], json!(1.5));
    assert_eq!(done[1]["queued_at"], json!(996.0));
    assert_eq!(done[1]["worker_start_at"], json!(1000.0));
    // A lookup of the operation (WaitExecution) finds the retry, not the lost
    // attempt.
    let filters_before = nebius.filter_count();
    let mut found = router
        .filter_operations(OperationFilter {
            client_operation_id: Some(first.clone()),
            ..Default::default()
        })
        .await?;
    let looked_up = found.next().await.expect("the operation is found");
    assert_eq!(nebius.filter_count(), filters_before + 1);
    assert_eq!(operation_id_of(looked_up.as_ref()).await, first);
    Ok(())
}

/// The retries of one action are capped (`max_retries`): past them the last
/// fault is the action's end, and nothing is placed again.
#[nativelink_test]
async fn retries_stop_at_the_cap() -> Result<(), Error> {
    let modal = RecordingScheduler::new("MODAL", &[]);
    let cloud = RecordingScheduler::new("CLOUD", &[]);
    let placer = FakePlacer::start(|request, _| {
        if request["op"] == "place" {
            json!({"scheduler": "MODAL"})
        } else {
            json!({})
        }
    });
    let router = PlatformRouterScheduler::new(
        &placed_spec(&placer.socket, &["MODAL"], 2),
        &children(&[&modal, &cloud]),
    )?;
    let mut result = router
        .add_action(
            OperationId::default(),
            action_with(&[("gpu_arch", "sm_90a")]),
        )
        .await?;
    let watch = background_spawn!("placement_test_3", async move { result.changed().await });
    for attempt in 0..3 {
        while modal.added_count() <= attempt {
            tokio::time::sleep(std::time::Duration::from_millis(10)).await;
        }
        modal.send(attempt, lost());
    }
    let (state, _) = watch.await.unwrap()?;
    assert!(matches!(&state.stage, ActionStage::Completed(r) if r.error.is_some()));
    assert_eq!(placer.of("place").len(), 3);
    assert_eq!(modal.added_count(), 3);
    let done = placer.of("done");
    assert_eq!(
        done.iter()
            .map(|d| d["retried"].clone())
            .collect::<Vec<_>>(),
        vec![json!(true), json!(true), json!(false)]
    );
    Ok(())
}

/// A non-zero exit is a result and a timeout is the command's own: neither is
/// retried.
#[nativelink_test]
async fn a_failing_exit_and_a_timeout_are_results_never_retried() -> Result<(), Error> {
    for (stage, outcome) in [
        (completed(1, None), "result"),
        (
            completed(-1, Some(make_err!(Code::DeadlineExceeded, "timed out"))),
            "timeout",
        ),
    ] {
        let modal = RecordingScheduler::new("MODAL", &[]);
        let cloud = RecordingScheduler::new("CLOUD", &[]);
        let placer = FakePlacer::start(|request, _| {
            if request["op"] == "place" {
                json!({"scheduler": "MODAL"})
            } else {
                json!({})
            }
        });
        let router = PlatformRouterScheduler::new(
            &placed_spec(&placer.socket, &["MODAL"], 2),
            &children(&[&modal, &cloud]),
        )?;
        let mut result = router
            .add_action(
                OperationId::default(),
                action_with(&[("gpu_arch", "sm_90a")]),
            )
            .await?;
        modal.send(0, stage);
        let (state, _) = result.changed().await?;
        assert!(matches!(state.stage, ActionStage::Completed(_)));
        assert_eq!(placer.of("place").len(), 1);
        let done = placer.of("done");
        assert_eq!(
            (&done[0]["outcome"], &done[0]["retried"]),
            (&json!(outcome), &json!(false))
        );
        // The child named the operation its own ("MODAL-1"), and the placer
        // hears of the attempt's end under the id it placed (its reservation's).
        assert_eq!(done[0]["operation"], placer.of("place")[0]["operation"]);
        assert_ne!(done[0]["operation"], json!("MODAL-1"));
    }
    Ok(())
}

/// While an attempt waits for a worker the router asks the placer; its word
/// that the workers will not come (a box that failed to start) places the
/// action again.
#[nativelink_test]
async fn a_queued_attempt_the_placer_faults_is_placed_again() -> Result<(), Error> {
    let modal = RecordingScheduler::new("MODAL", &[]);
    let nebius = RecordingScheduler::new("NEBIUS", &[]);
    let cloud = RecordingScheduler::new("CLOUD", &[]);
    let placer = FakePlacer::start(|request, places| match request["op"].as_str() {
        Some("place") => json!({"scheduler": if places == 1 { "NEBIUS" } else { "MODAL" }}),
        Some("check") if request["scheduler"] == "NEBIUS" => {
            json!({"fault": "nebius: its start failed (exit 3)"})
        }
        _ => json!({}),
    });
    let router = PlatformRouterScheduler::new(
        &placed_spec(&placer.socket, &["MODAL", "NEBIUS"], 2),
        &children(&[&modal, &nebius, &cloud]),
    )?;
    let mut result = router
        .add_action(
            OperationId::default(),
            action_with(&[("gpu_arch", "sm_90a")]),
        )
        .await?;
    let watch = background_spawn!("placement_test_4", async move { result.changed().await });
    while modal.added_count() == 0 {
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
    modal.send(0, completed(0, None));
    let (state, _) = watch.await.unwrap()?;
    assert!(matches!(&state.stage, ActionStage::Completed(r) if r.error.is_none()));
    let places = placer.of("place");
    assert_eq!(places[1]["tried"], json!(["NEBIUS"]));
    assert!(
        places[1]["why"]
            .as_str()
            .unwrap()
            .contains("its start failed")
    );
    Ok(())
}

/// A placed route needs the placer, and names `place` or `scheduler`, never
/// both.
#[nativelink_test]
async fn a_placed_route_is_refused_without_a_placer_or_beside_a_scheduler() -> Result<(), Error> {
    let modal = RecordingScheduler::new("MODAL", &[]);
    let cloud = RecordingScheduler::new("CLOUD", &[]);
    let mut no_placer = placed_spec("/x.sock", &["MODAL"], 2);
    no_placer.placer = None;
    let error = PlatformRouterScheduler::new(&no_placer, &children(&[&modal, &cloud])).unwrap_err();
    assert!(error.message_string().contains("no `placer`"), "{error:?}");
    let mut both = placed_spec("/x.sock", &["MODAL"], 2);
    both.routes[0].scheduler = "CLOUD".to_string();
    let error = PlatformRouterScheduler::new(&both, &children(&[&modal, &cloud])).unwrap_err();
    assert!(error.message_string().contains("never both"), "{error:?}");
    Ok(())
}

/// The placer is handed the request headers its spec names, from the
/// action's first request (a client's word on how this invocation is placed,
/// no part of the action's key), and no others.
#[nativelink_test]
async fn the_placer_is_handed_the_named_client_headers() -> Result<(), Error> {
    use opentelemetry::context::FutureExt;

    let modal = RecordingScheduler::new("MODAL", &[]);
    let cloud = RecordingScheduler::new("CLOUD", &[]);
    let placer = FakePlacer::start(|_, _| json!({"scheduler": "MODAL"}));
    let router = PlatformRouterScheduler::new(
        &placed_spec(&placer.socket, &["MODAL"], 2),
        &children(&[&modal, &cloud]),
    )?;
    let headers = ClientHeaders(Arc::new(HashMap::from([
        ("x-fsla-time-value".to_string(), "0".to_string()),
        ("authorization".to_string(), "secret".to_string()),
    ])));
    router
        .add_action(
            OperationId::default(),
            action_with(&[("gpu_arch", "sm_90a")]),
        )
        .with_context(opentelemetry::Context::current().with_value(headers))
        .await?;
    router
        .add_action(
            OperationId::default(),
            action_with(&[("gpu_arch", "sm_90a")]),
        )
        .await?;
    let places = placer.of("place");
    assert_eq!(places[0]["headers"], json!({"x-fsla-time-value": "0"}));
    assert_eq!(places[1]["headers"], json!({}));
    Ok(())
}

/// The placer is handed what Bazel's `RequestMetadata` says the action is --
/// its mnemonic, its target's label and its configuration's id -- from the
/// action's first request, and `null` for each where the client sent none.
#[nativelink_test]
async fn the_placer_is_handed_the_action_s_mnemonic_target_and_configuration() -> Result<(), Error>
{
    use opentelemetry::KeyValue;
    use opentelemetry::baggage::BaggageExt;
    use opentelemetry::context::FutureExt;

    let modal = RecordingScheduler::new("MODAL", &[]);
    let cloud = RecordingScheduler::new("CLOUD", &[]);
    let placer = FakePlacer::start(|_, _| json!({"scheduler": "MODAL"}));
    let router = PlatformRouterScheduler::new(
        &placed_spec(&placer.socket, &["MODAL"], 2),
        &children(&[&modal, &cloud]),
    )?;
    let metadata = request_metadata_to_baggage(&RequestMetadata {
        action_mnemonic: "CudaArmCompile".to_string(),
        target_id: "//csrc/fsla:carry".to_string(),
        configuration_id: "k8-opt".to_string(),
        ..Default::default()
    });
    let context = opentelemetry::Context::current()
        .with_baggage(vec![KeyValue::new(BAZEL_METADATA_KEY, metadata)]);
    router
        .add_action(
            OperationId::default(),
            action_with(&[("gpu_arch", "sm_90a")]),
        )
        .with_context(context)
        .await?;
    router
        .add_action(
            OperationId::default(),
            action_with(&[("gpu_arch", "sm_90a")]),
        )
        .await?;
    let places = placer.of("place");
    assert_eq!(places[0]["mnemonic"], json!("CudaArmCompile"));
    assert_eq!(places[0]["target"], json!("//csrc/fsla:carry"));
    assert_eq!(places[0]["configuration"], json!("k8-opt"));
    assert_eq!(places[1]["mnemonic"], Value::Null);
    assert_eq!(places[1]["target"], Value::Null);
    assert_eq!(places[1]["configuration"], Value::Null);
    Ok(())
}

/// The placer's `done` requests, waited for until there are `count` (at most
/// five seconds: a dropped watcher tells the placer from a task of its own).
async fn dones(placer: &FakePlacer, count: usize) -> Vec<Value> {
    for _ in 0..500 {
        let done = placer.of("done");
        if done.len() >= count {
            return done;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    placer.of("done")
}

/// A `done` the placer refuses to hear (its socket is not there, as when its
/// backlog is full or it restarts) is sent again until it is heard, from a
/// task of its own: the action's completion does not wait for it.
#[nativelink_test]
async fn a_done_the_placer_refused_is_told_again_when_it_is_back() -> Result<(), Error> {
    let modal = RecordingScheduler::new("MODAL", &[]);
    let cloud = RecordingScheduler::new("CLOUD", &[]);
    let answer = |request: &Value, _: usize| {
        if request["op"] == "place" {
            json!({"scheduler": "MODAL"})
        } else {
            json!({})
        }
    };
    let placer = FakePlacer::start(answer);
    let router = PlatformRouterScheduler::new(
        &placed_spec(&placer.socket, &["MODAL"], 2),
        &children(&[&modal, &cloud]),
    )?;
    let mut result = router
        .add_action(
            OperationId::default(),
            action_with(&[("gpu_arch", "sm_90a")]),
        )
        .await?;
    // The placer goes: connects are refused.
    std::fs::remove_file(&placer.socket).unwrap();
    modal.send(0, completed(0, None));
    let started = std::time::Instant::now();
    loop {
        let (state, _) = result.changed().await?;
        if matches!(state.stage, ActionStage::Completed(_)) {
            break;
        }
    }
    assert!(
        started.elapsed() < std::time::Duration::from_secs(2),
        "the completion waited on the placer"
    );
    tokio::time::sleep(std::time::Duration::from_millis(700)).await;
    assert_eq!(placer.of("done").len(), 0, "nobody was there to hear it");
    // It is back: the done arrives, once.
    let back = FakePlacer::start_at(std::path::Path::new(&placer.socket), answer);
    let done = dones(&back, 1).await;
    assert_eq!(done.len(), 1, "{done:?}");
    assert_eq!(done[0]["outcome"], json!("result"));
    tokio::time::sleep(std::time::Duration::from_millis(500)).await;
    assert_eq!(back.of("done").len(), 1);
    Ok(())
}

/// Amendment 7: an operation nobody watches any more (Bazel cancelled the
/// step, its client went) before its attempt ended is told to the placer as
/// `cancelled`, once, when its last watcher goes -- a lookup's watcher going
/// while the client's lives tells nothing -- so the placer lets its
/// reservation go.
#[nativelink_test]
async fn a_placed_action_nobody_watches_any_more_lets_its_reservation_go() -> Result<(), Error> {
    let modal = RecordingScheduler::new("MODAL", &[]);
    let cloud = RecordingScheduler::new("CLOUD", &[]);
    let placer = FakePlacer::start(|request, _| {
        if request["op"] == "place" {
            json!({"scheduler": "MODAL"})
        } else {
            json!({})
        }
    });
    let router = PlatformRouterScheduler::new(
        &placed_spec(&placer.socket, &["MODAL"], 2),
        &children(&[&modal, &cloud]),
    )?;
    let result = router
        .add_action(
            OperationId::default(),
            action_with(&[("gpu_arch", "sm_90a")]),
        )
        .await?;
    let operation = operation_id_of(result.as_ref()).await;
    let looked_up = router
        .filter_operations(OperationFilter {
            client_operation_id: Some(operation.clone()),
            ..Default::default()
        })
        .await?
        .next()
        .await
        .expect("the operation is found");
    drop(looked_up);
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert_eq!(placer.of("done").len(), 0, "the client still watches");
    drop(result);
    let done = dones(&placer, 1).await;
    assert_eq!(done.len(), 1, "{done:?}");
    assert_eq!(
        (
            &done[0]["scheduler"],
            &done[0]["attempt"],
            &done[0]["outcome"],
            &done[0]["retried"]
        ),
        (
            &json!("MODAL"),
            &json!(0),
            &json!("cancelled"),
            &json!(false)
        )
    );
    assert_eq!(done[0]["operation"], placer.of("place")[0]["operation"]);
    // A later lookup watches the attempt its child kept; its end was told.
    let mut again = router
        .filter_operations(OperationFilter {
            client_operation_id: Some(operation),
            ..Default::default()
        })
        .await?
        .next()
        .await
        .expect("the operation is found again");
    // Each lookup of the recording child is a watch of its own: the third.
    modal.send(2, completed(0, None));
    let (state, _) = again.changed().await?;
    assert!(matches!(state.stage, ActionStage::Completed(_)));
    drop(again);
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    assert_eq!(placer.of("done").len(), 1);
    Ok(())
}

/// An action whose end its watcher told is never told again when the watcher
/// goes.
#[nativelink_test]
async fn a_placed_action_that_ended_is_told_once() -> Result<(), Error> {
    let modal = RecordingScheduler::new("MODAL", &[]);
    let cloud = RecordingScheduler::new("CLOUD", &[]);
    let placer = FakePlacer::start(|request, _| {
        if request["op"] == "place" {
            json!({"scheduler": "MODAL"})
        } else {
            json!({})
        }
    });
    let router = PlatformRouterScheduler::new(
        &placed_spec(&placer.socket, &["MODAL"], 2),
        &children(&[&modal, &cloud]),
    )?;
    let mut result = router
        .add_action(
            OperationId::default(),
            action_with(&[("gpu_arch", "sm_90a")]),
        )
        .await?;
    modal.send(0, completed(0, None));
    result.changed().await?;
    drop(result);
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let done = placer.of("done");
    assert_eq!(done.len(), 1, "{done:?}");
    assert_eq!(done[0]["outcome"], json!("result"));
    Ok(())
}

/// An attempt abandoned while it is added to its child (Bazel cancels the
/// step while the router waits on the child) is told to the placer as
/// `cancelled`: it was placed, so it holds a reservation.
#[nativelink_test]
async fn an_attempt_abandoned_while_it_is_added_is_told_cancelled() -> Result<(), Error> {
    let silent: Arc<dyn KnownPlatformPropertyProvider> =
        Arc::new(SilentScheduler { name: "MODAL" });
    let cloud = RecordingScheduler::new("CLOUD", &[]);
    let cloud_child: Arc<dyn KnownPlatformPropertyProvider> = cloud.clone();
    let placer = FakePlacer::start(|request, _| {
        if request["op"] == "place" {
            json!({"scheduler": "MODAL"})
        } else {
            json!({})
        }
    });
    let router = Arc::new(PlatformRouterScheduler::new(
        &placed_spec(&placer.socket, &["MODAL"], 2),
        &HashMap::from([
            ("MODAL".to_string(), silent),
            ("CLOUD".to_string(), cloud_child),
        ]),
    )?);
    let adding = router.clone();
    let add = background_spawn!("placement_test_abandoned", async move {
        drop(
            adding
                .add_action(
                    OperationId::default(),
                    action_with(&[("gpu_arch", "sm_90a")]),
                )
                .await,
        );
    });
    while placer.of("place").is_empty() {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert_eq!(placer.of("done").len(), 0);
    add.abort();
    drop(add.await);
    let done = dones(&placer, 1).await;
    assert_eq!(done.len(), 1, "{done:?}");
    assert_eq!(
        (
            &done[0]["scheduler"],
            &done[0]["attempt"],
            &done[0]["outcome"]
        ),
        (&json!("MODAL"), &json!(0), &json!("cancelled"))
    );
    Ok(())
}
