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
use core::sync::atomic::{AtomicU64, Ordering};
use core::time::Duration;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;

use async_trait::async_trait;
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use lru::LruCache;
use nativelink_config::schedulers::{PlatformRouteValue, PlatformRouterSpec};
use nativelink_error::{Code, Error, ResultExt, make_err, make_input_err};
use nativelink_metric::{MetricsComponent, RootMetricsComponent};
use nativelink_util::action_messages::{ActionInfo, OperationId};
use nativelink_util::operation_state_manager::{
    ActionStateResult, ActionStateResultStream, ClientStateManager, OperationFilter,
};
use parking_lot::Mutex;
use tracing::{debug, warn};

use crate::known_platform_property_provider::KnownPlatformPropertyProvider;

/// One route: the properties it requires and the child it sends to.
#[derive(Debug)]
struct Route {
    platform_properties: Vec<(String, PlatformRouteValue)>,
    child: usize,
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

/// Sends each action to the first child scheduler whose route matches the
/// action's platform properties (else the default child), and each lookup of
/// an operation to the child that took it.
#[derive(MetricsComponent)]
pub struct PlatformRouterScheduler {
    routes: Vec<Route>,
    default_child: Option<usize>,
    child_names: Vec<String>,
    children: Vec<Arc<dyn KnownPlatformPropertyProvider>>,
    /// How long a child may take to answer (`child_timeout_s`); None: no limit.
    child_timeout: Option<Duration>,
    /// The child each recently added operation went to, by client operation id.
    operations: Mutex<LruCache<OperationId, usize>>,
    known_properties: Mutex<HashMap<String, Vec<String>>>,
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
}

impl core::fmt::Debug for PlatformRouterScheduler {
    fn fmt(&self, f: &mut core::fmt::Formatter<'_>) -> core::fmt::Result {
        f.debug_struct("PlatformRouterScheduler")
            .field("routes", &self.routes)
            .field("default_child", &self.default_child)
            .field("child_names", &self.child_names)
            .field("child_timeout", &self.child_timeout)
            .finish_non_exhaustive()
    }
}

impl PlatformRouterScheduler {
    /// `schedulers` must hold every scheduler the spec names, by name.
    pub fn new<S: BuildHasher>(
        spec: &PlatformRouterSpec,
        schedulers: &HashMap<String, Arc<dyn KnownPlatformPropertyProvider>, S>,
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
            let child = child_index(&route.scheduler, &format!("route {index}"))?;
            // Sorted so the Debug output and the error messages are stable.
            let platform_properties: BTreeMap<_, _> = route
                .platform_properties
                .iter()
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect();
            routes.push(Route {
                platform_properties: platform_properties.into_iter().collect(),
                child,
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
        Ok(Self {
            routes,
            default_child,
            child_names,
            children,
            child_timeout: (spec.child_timeout_s != 0)
                .then(|| Duration::from_secs(spec.child_timeout_s)),
            operations: Mutex::new(LruCache::new(capacity)),
            known_properties: Mutex::new(HashMap::new()),
            routed_actions: AtomicU64::new(0),
            unrouted_actions: AtomicU64::new(0),
            probed_lookups: AtomicU64::new(0),
            child_timeouts: AtomicU64::new(0),
        })
    }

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

    /// The child an action with these platform properties goes to.
    fn route(&self, platform_properties: &HashMap<String, String>) -> Result<usize, Error> {
        if let Some(route) = self
            .routes
            .iter()
            .find(|route| route.matches(platform_properties))
        {
            return Ok(route.child);
        }
        self.default_child.ok_or_else(|| {
            self.unrouted_actions
                .fetch_add(1, Ordering::Relaxed);
            let sorted: BTreeMap<_, _> = platform_properties.iter().collect();
            make_err!(
                Code::InvalidArgument,
                "No platform_router route matches the action's platform properties {sorted:?} and no default_scheduler is set; routes: {:?}",
                self.routes
                    .iter()
                    .map(|route| (&route.platform_properties, &self.child_names[route.child]))
                    .collect::<Vec<_>>()
            )
        })
    }

    async fn inner_get_known_properties(&self, instance_name: &str) -> Result<Vec<String>, Error> {
        if let Some(known) = self.known_properties.lock().get(instance_name) {
            return Ok(known.clone());
        }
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
        for (index, (name, child)) in self.child_names.iter().zip(&self.children).enumerate() {
            match self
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
        let child = self.route(&action_info.platform_properties)?;
        let name = &self.child_names[child];
        debug!(child = name, digest = %action_info.digest(), "platform_router routing action");
        let result = self
            .bounded(
                child,
                "an action",
                self.children[child].add_action(client_operation_id, action_info),
            )
            .await
            .err_tip(|| format!("In PlatformRouterScheduler::add_action to '{name}'"))?;
        self.routed_actions.fetch_add(1, Ordering::Relaxed);
        // The child names the operation (a grpc child takes the upstream's
        // name), so its own state says which id later lookups will carry.
        let (state, _) = result
            .as_state()
            .await
            .err_tip(|| format!("In PlatformRouterScheduler::add_action reading '{name}' state"))?;
        self.operations
            .lock()
            .put(state.client_operation_id.clone(), child);
        Ok(result)
    }

    async fn inner_filter_operations(
        &self,
        filter: OperationFilter,
    ) -> Result<ActionStateResultStream<'_>, Error> {
        if let Some(client_operation_id) = filter.client_operation_id.clone() {
            let remembered = self.operations.lock().get(&client_operation_id).copied();
            if let Some(child) = remembered {
                return self.children[child]
                    .filter_operations(filter)
                    .await
                    .err_tip(|| {
                        format!(
                            "In PlatformRouterScheduler::filter_operations of '{}'",
                            self.child_names[child]
                        )
                    });
            }
            // Forgotten (evicted, or added before a restart): the first child
            // that knows the operation answers.
            self.probed_lookups.fetch_add(1, Ordering::Relaxed);
            for (child, scheduler) in self.children.iter().enumerate() {
                let mut found = match self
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
                            child = self.child_names[child],
                            ?error,
                            "platform_router probe failed"
                        );
                        continue;
                    }
                };
                if let Some(first) = found.next().await {
                    self.operations.lock().put(client_operation_id, child);
                    return Ok(stream::once(async move { first }).chain(found).boxed());
                }
            }
            return Ok(stream::empty().boxed());
        }
        // Not one operation: every child's matches, from each child that
        // supports the filter.
        let mut streams: Vec<BoxStream<'_, Box<dyn ActionStateResult>>> = Vec::new();
        let mut first_error = None;
        for (name, child) in self.child_names.iter().zip(&self.children) {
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
