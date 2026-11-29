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

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

mod utils {
    pub(crate) mod scheduler_utils;
}

use async_trait::async_trait;
use futures::{StreamExt, join};
use nativelink_config::schedulers::{
    PlatformRoute, PlatformRouteValue, PlatformRouterSpec, SchedulerSpec, SimpleSpec,
};
use nativelink_error::{Code, Error};
use nativelink_macro::nativelink_test;
use nativelink_metric::{MetricsComponent, RootMetricsComponent};
use nativelink_scheduler::default_scheduler_factory::{
    referenced_schedulers, scheduler_factory_with_schedulers,
};
use nativelink_scheduler::known_platform_property_provider::KnownPlatformPropertyProvider;
use nativelink_scheduler::mock_scheduler::MockActionScheduler;
use nativelink_scheduler::platform_router_scheduler::PlatformRouterScheduler;
use nativelink_store::store_manager::StoreManager;
use nativelink_util::action_messages::{ActionInfo, ActionStage, ActionState, OperationId};
use nativelink_util::common::DigestInfo;
use nativelink_util::operation_state_manager::{
    ActionStateResult, ActionStateResultStream, ClientStateManager, OperationFilter,
};
use parking_lot::Mutex;
use pretty_assertions::assert_eq;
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
