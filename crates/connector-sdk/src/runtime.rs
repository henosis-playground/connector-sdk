//! Durable level-triggered runtime shared by every connector.

use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use henosis_proto::proto::henosis::v1::ReconcileSliceRequestView;
use serde::Deserialize;
use serde::Serialize;
use thiserror::Error;
use tokio::sync::Mutex;
use tokio::sync::RwLock;
use tracing::Instrument as _;
use tracing::Level;
use tracing::Span;

use crate::ApplyOutcome;
use crate::Callback;
use crate::ConcurrencyScope;
use crate::Connector;
use crate::ContractError;
use crate::Diagnostic;
use crate::Disposition;
use crate::PassContext;
use crate::PlanOutcome;
use crate::RetireContext;
use crate::RetireOutcome;
use crate::TargetSlice;
use crate::artifacts;
use crate::artifacts::PlanIdentity;
use crate::artifacts::PlanReference;
use crate::artifacts::PlanStatus;
use crate::artifacts::PlanStore;
use crate::report;
use crate::report::ReportSnapshot;

/// Persistent runtime layout and retry policy.
#[derive(Clone)]
pub struct RuntimeConfig {
    /// Connector-owned durable state root used only for checkpoints and caches.
    pub state_dir: PathBuf,
    /// Authoritative plan store. Production services use S2.
    pub plan_store: Arc<dyn PlanStore>,
    /// Delay after unexpected runtime/callback failures.
    pub failure_retry: Duration,
}

impl RuntimeConfig {
    /// Construct with an explicit authoritative plan store and conservative
    /// two-second failure retry.
    pub fn new(state_dir: PathBuf, plan_store: Arc<dyn PlanStore>) -> Self {
        Self {
            state_dir,
            plan_store,
            failure_retry: Duration::from_secs(2),
        }
    }
}

impl std::fmt::Debug for RuntimeConfig {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("RuntimeConfig")
            .field("state_dir", &self.state_dir)
            .field("plan_store", &"dyn PlanStore")
            .field("failure_retry", &self.failure_retry)
            .finish()
    }
}

/// RPC-visible runtime failure classification.
#[derive(Debug, Error)]
pub enum RuntimeError {
    /// Shared wire or connector context is invalid.
    #[error("invalid slice: {0}")]
    Invalid(#[from] ContractError),
    /// Graph was terminally retired.
    #[error("graph is retired")]
    Retired,
    /// Equal sequence was reused for different desired contents.
    #[error("slice sequence {0} was already accepted with different contents")]
    SequenceConflict(u64),
    /// Durable state or an invariant failed.
    #[error("connector runtime state failure: {0}")]
    State(String),
    /// Core callback remained unavailable after bounded retries.
    #[error("core callback unavailable: {0}")]
    Callback(String),
    /// Connector target policy blocked retirement.
    #[error("retirement blocked: {0}")]
    Retirement(String),
    /// Retirement was durably accepted and remains in progress.
    #[error("retirement is pending: {0}")]
    RetirementPending(String),
}

impl RuntimeError {
    pub(crate) fn state(error: impl std::fmt::Display) -> Self {
        Self::State(error.to_string())
    }
}

/// The shared controller. Connector authors normally construct it through
/// [`crate::serve`].
pub struct Runtime<C>
where
    C: Connector,
{
    config: RuntimeConfig,
    connector: C,
    callback: Arc<dyn Callback>,
    graph_locks: RwLock<HashMap<[u8; 16], Arc<Mutex<()>>>>,
    effect_locks: RwLock<HashMap<String, Arc<Mutex<()>>>>,
    scheduler: Mutex<HashMap<[u8; 16], ScheduleState>>,
}

#[derive(Clone, Copy, Debug, Default)]
struct ScheduleState {
    running: bool,
    requested: bool,
    delay: Duration,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(bound(
    serialize = "D: Serialize",
    deserialize = "D: serde::de::DeserializeOwned"
))]
struct Checkpoint<D> {
    slice: TargetSlice,
    desired_digest: [u8; 32],
    desired: D,
    #[serde(default)]
    plan: Option<PlanReference>,
    #[serde(default)]
    last_report: Option<ReportSnapshot>,
    #[serde(default)]
    retirement: Option<RetirementRequest>,
    #[serde(default)]
    retired: bool,
}

#[derive(Clone, Copy, Debug, Serialize, Deserialize)]
struct RetirementRequest {
    generation: u64,
    sequence: u64,
}

impl<C> Runtime<C>
where
    C: Connector,
{
    /// Construct a runtime around one target lifecycle implementation.
    pub fn new(
        config: RuntimeConfig,
        connector: C,
        callback: Arc<dyn Callback>,
    ) -> Result<Arc<Self>, RuntimeError> {
        fs::create_dir_all(config.state_dir.join("graphs")).map_err(RuntimeError::state)?;
        Ok(Arc::new(Self {
            config,
            connector,
            callback,
            graph_locks: RwLock::new(HashMap::new()),
            effect_locks: RwLock::new(HashMap::new()),
            scheduler: Mutex::new(HashMap::new()),
        }))
    }

    /// Connector registry key.
    pub fn connector_name(&self) -> &'static str {
        self.connector.name()
    }

    /// Validate and durably accept a complete level before acknowledgement.
    pub async fn accept(
        self: &Arc<Self>,
        request: &ReconcileSliceRequestView<'_>,
    ) -> Result<u64, RuntimeError> {
        let slice = TargetSlice::from_request(self.connector.name(), request)?;
        let mut desired = self.connector.decode(&slice)?;
        let graph_id = slice.graph_id;
        let sequence = slice.sequence;
        let digest = slice.desired_digest();
        let lock = self.graph_lock(graph_id).await;
        let _guard = lock.lock().await;
        if let Some(current) = self.load(graph_id)? {
            if current.retired || current.retirement.is_some() {
                return Err(RuntimeError::Retired);
            }
            if sequence < current.slice.sequence {
                return Ok(current.slice.sequence);
            }
            if sequence == current.slice.sequence {
                if digest != current.desired_digest {
                    return Err(RuntimeError::SequenceConflict(sequence));
                }
                if current
                    .last_report
                    .as_ref()
                    .is_some_and(ReportSnapshot::is_ready)
                {
                    return Ok(sequence);
                }
                drop(_guard);
                self.schedule(graph_id, Duration::ZERO).await;
                return Ok(sequence);
            }
            if slice.generation < current.slice.generation {
                return Err(RuntimeError::State(format!(
                    "slice generation {} precedes retained generation {}",
                    slice.generation, current.slice.generation
                )));
            }
            if slice.generation == current.slice.generation
                && slice.components != current.slice.components
            {
                return Err(RuntimeError::State(
                    "component definitions changed within one graph generation".into(),
                ));
            }
            self.connector.prepare_transition(
                &current.slice,
                &current.desired,
                &slice,
                &mut desired,
            )?;
        }
        self.save(&Checkpoint {
            slice,
            desired_digest: digest,
            desired,
            plan: None,
            last_report: None,
            retirement: None,
            retired: false,
        })?;
        drop(_guard);
        self.schedule(graph_id, Duration::ZERO).await;
        Ok(sequence)
    }

    /// Fetch and verify every exact retained level, then resume scheduling.
    pub async fn resume(self: &Arc<Self>) -> Result<usize, RuntimeError> {
        let mut count = 0;
        for entry in
            fs::read_dir(self.config.state_dir.join("graphs")).map_err(RuntimeError::state)?
        {
            let path = entry.map_err(RuntimeError::state)?.path();
            if path.extension().and_then(|value| value.to_str()) != Some("json") {
                continue;
            }
            let checkpoint = self.load_path(&path)?;
            if checkpoint.retired {
                continue;
            }
            if checkpoint.retirement.is_some() {
                self.schedule(checkpoint.slice.graph_id, Duration::ZERO)
                    .await;
                count += 1;
                continue;
            }
            let recovered = self
                .callback
                .fetch_slice(
                    self.connector.name(),
                    checkpoint.slice.graph_id,
                    checkpoint.slice.sequence,
                )
                .await
                .map_err(|error| RuntimeError::Callback(error.to_string()))?;
            let recovered = TargetSlice::from_recovered(self.connector.name(), &recovered)?;
            if recovered.desired_digest() != checkpoint.desired_digest {
                return Err(RuntimeError::SequenceConflict(checkpoint.slice.sequence));
            }
            if !checkpoint
                .last_report
                .as_ref()
                .is_some_and(ReportSnapshot::is_ready)
            {
                self.schedule(checkpoint.slice.graph_id, Duration::ZERO)
                    .await;
            }
            count += 1;
        }
        Ok(count)
    }

    /// Durably accept target-owned retirement and persist the terminal fence.
    /// A waiting target outcome remains scheduled across process restart.
    pub async fn retire(
        self: &Arc<Self>,
        graph_id: [u8; 16],
        generation: u64,
        sequence: u64,
    ) -> Result<u64, RuntimeError> {
        let lock = self.graph_lock(graph_id).await;
        let _guard = lock.lock().await;
        let mut checkpoint = self.load(graph_id)?;
        if let Some(current) = &mut checkpoint {
            if generation != current.slice.generation || sequence < current.slice.sequence {
                return Err(RuntimeError::State(
                    "retire identity does not match the retained level".into(),
                ));
            }
            if current.retired {
                return Ok(generation);
            }
            current.retirement = Some(RetirementRequest {
                generation,
                sequence,
            });
            current.plan = None;
            current.last_report = None;
            self.save(current)?;
        }
        let outcome = self
            .connector
            .retire(
                RetireContext {
                    connector: self.connector.name(),
                    graph_id,
                    generation,
                    sequence,
                },
                checkpoint.as_ref().map(|value| &value.desired),
            )
            .await;
        match outcome {
            RetireOutcome::Absent | RetireOutcome::Orphaned => {
                if let Some(checkpoint) = &mut checkpoint {
                    checkpoint.retired = true;
                    checkpoint.retirement = None;
                    self.save(checkpoint)?;
                }
                Ok(generation)
            }
            RetireOutcome::Waiting(retry) => {
                drop(_guard);
                self.schedule(graph_id, retry.after).await;
                Err(RuntimeError::RetirementPending(format!(
                    "target requested retry after {:?}",
                    retry.after
                )))
            }
            RetireOutcome::Blocked(diagnostics) => Err(RuntimeError::Retirement(
                diagnostics
                    .into_iter()
                    .map(|diagnostic| diagnostic.message)
                    .collect::<Vec<_>>()
                    .join("; "),
            )),
        }
    }

    async fn reconcile_once(
        self: &Arc<Self>,
        graph_id: [u8; 16],
    ) -> Result<Option<Duration>, RuntimeError> {
        let lock = self.graph_lock(graph_id).await;
        let _graph_guard = lock.lock().await;
        let mut checkpoint = self
            .load(graph_id)?
            .ok_or_else(|| RuntimeError::State("accepted checkpoint is missing".into()))?;
        if checkpoint.retired {
            return Ok(None);
        }
        if let Some(retirement) = checkpoint.retirement {
            let outcome = self
                .connector
                .retire(
                    RetireContext {
                        connector: self.connector.name(),
                        graph_id,
                        generation: retirement.generation,
                        sequence: retirement.sequence,
                    },
                    Some(&checkpoint.desired),
                )
                .await;
            return match outcome {
                RetireOutcome::Absent | RetireOutcome::Orphaned => {
                    checkpoint.retired = true;
                    checkpoint.retirement = None;
                    checkpoint.plan = None;
                    checkpoint.last_report = None;
                    self.save(&checkpoint)?;
                    Ok(None)
                }
                RetireOutcome::Waiting(retry) => Ok(Some(retry.after)),
                RetireOutcome::Blocked(diagnostics) => Err(RuntimeError::Retirement(
                    diagnostics
                        .into_iter()
                        .map(|diagnostic| diagnostic.message)
                        .collect::<Vec<_>>()
                        .join("; "),
                )),
            };
        }
        let slice = checkpoint.slice.clone();
        let scope = self.connector.concurrency_scope(&checkpoint.desired);
        let scope_name = scope_name(&scope);
        let span = tracing::span!(
            Level::INFO,
            "connector.reconcile_slice",
            { crate::telemetry::GRAPH_ID } = %hex::encode(graph_id),
            { crate::telemetry::GRAPH_GENERATION } = %slice.generation,
            { crate::telemetry::SLICE_SEQUENCE } = %slice.sequence,
            { crate::telemetry::CONNECTOR_NAME } = self.connector.name(),
            { crate::telemetry::COMPONENT_COUNT } = slice.components.len(),
            { crate::telemetry::CONCURRENCY_SCOPE } = scope_name,
            { crate::telemetry::RECONCILE_PHASE } = tracing::field::Empty,
            { crate::telemetry::RECONCILE_OUTCOME } = tracing::field::Empty,
            { crate::telemetry::PLAN_ID } = tracing::field::Empty,
            { crate::telemetry::REPORT_ATTEMPT_COUNT } = tracing::field::Empty,
        );
        async {
            if let Some(snapshot) = &checkpoint.last_report {
                self.deliver(snapshot).await?;
                if snapshot.terminal {
                    Span::current().record(crate::telemetry::RECONCILE_OUTCOME, "re_reported");
                    return Ok(None);
                }
            }

            let _effect_guard = match scope {
                ConcurrencyScope::Graph => None,
                ConcurrencyScope::Connector => Some(
                    self.effect_lock("connector".into())
                        .await
                        .lock_owned()
                        .await,
                ),
                ConcurrencyScope::Key(key) => Some(
                    self.effect_lock(format!("key:{key}"))
                        .await
                        .lock_owned()
                        .await,
                ),
            };
            let idempotency_key = format!(
                "{}:{}:{}:{}",
                self.connector.name(),
                hex::encode(graph_id),
                slice.generation,
                slice.sequence
            );
            let context = PassContext {
                connector: self.connector.name(),
                graph_id,
                generation: slice.generation,
                sequence: slice.sequence,
                idempotency_key: &idempotency_key,
            };

            if let Some(reference) = checkpoint.plan.clone() {
                Span::current().record(crate::telemetry::RECONCILE_PHASE, "apply");
                Span::current().record(crate::telemetry::PLAN_ID, &reference.digest);
                let approved = artifacts::load(
                    &self.config.state_dir,
                    self.config.plan_store.as_ref(),
                    graph_id,
                    &reference,
                )
                .await?;
                let outcome = self
                    .connector
                    .apply(context, &checkpoint.desired, &approved)
                    .await;
                return self.handle_apply(&mut checkpoint, context, outcome).await;
            }

            Span::current().record(crate::telemetry::RECONCILE_PHASE, "observe");
            let observed = match self.connector.observe(context, &checkpoint.desired).await {
                Ok(observed) => observed,
                Err(outcome) => {
                    return self.handle_plan_outcome(&mut checkpoint, outcome).await;
                }
            };
            Span::current().record(crate::telemetry::RECONCILE_PHASE, "plan");
            let outcome = self
                .connector
                .plan(context, &checkpoint.desired, &observed)
                .await;
            self.handle_plan_outcome(&mut checkpoint, outcome).await
        }
        .instrument(span)
        .await
    }

    async fn handle_plan_outcome(
        &self,
        checkpoint: &mut Checkpoint<C::Desired>,
        outcome: PlanOutcome<C::Plan>,
    ) -> Result<Option<Duration>, RuntimeError> {
        match outcome {
            PlanOutcome::Ready {
                proposal,
                outputs,
                diagnostics,
                publication,
            } => {
                let reference = self
                    .persist_plan(checkpoint, PlanStatus::Ready, &proposal)
                    .await?;
                Span::current().record(crate::telemetry::PLAN_ID, &reference.digest);
                checkpoint.plan = None;
                let publication_id = self.connector.publication_id(&checkpoint.slice, &outputs);
                let snapshot = report::build(
                    &checkpoint.slice,
                    Disposition::Ready,
                    outputs,
                    diagnostics,
                    publication,
                    publication_id,
                )?;
                self.publish(checkpoint, snapshot).await?;
                Span::current().record(crate::telemetry::RECONCILE_OUTCOME, "ready");
                Ok(None)
            }
            PlanOutcome::Apply(proposal) => {
                if proposal.plan.is_none() {
                    return Err(RuntimeError::State(
                        "apply outcome contains no executable plan".into(),
                    ));
                }
                let reference = self
                    .persist_plan(checkpoint, PlanStatus::Apply, &proposal)
                    .await?;
                Span::current().record(crate::telemetry::PLAN_ID, &reference.digest);
                checkpoint.plan = Some(reference);
                let snapshot = report::build(
                    &checkpoint.slice,
                    Disposition::Reconciling,
                    Vec::new(),
                    vec![Diagnostic::info(
                        "connector.plan.approved",
                        "authoritative S2 plan appended; apply is scheduled",
                    )],
                    None,
                    None,
                )?;
                self.publish(checkpoint, snapshot).await?;
                Span::current().record(crate::telemetry::RECONCILE_OUTCOME, "planned");
                Ok(Some(Duration::ZERO))
            }
            PlanOutcome::Failed {
                proposal,
                diagnostics,
            } => {
                let reference = self
                    .persist_plan(checkpoint, PlanStatus::Failed, &proposal)
                    .await?;
                Span::current().record(crate::telemetry::PLAN_ID, &reference.digest);
                checkpoint.plan = None;
                let snapshot = report::build(
                    &checkpoint.slice,
                    Disposition::Failed,
                    Vec::new(),
                    diagnostics,
                    None,
                    None,
                )?;
                self.publish(checkpoint, snapshot).await?;
                Span::current().record(crate::telemetry::RECONCILE_OUTCOME, "failed");
                Ok(None)
            }
            PlanOutcome::Waiting {
                proposal,
                diagnostics,
                retry,
            } => {
                let reference = self
                    .persist_plan(checkpoint, PlanStatus::Blocked, &proposal)
                    .await?;
                Span::current().record(crate::telemetry::PLAN_ID, &reference.digest);
                checkpoint.plan = None;
                let snapshot = report::build(
                    &checkpoint.slice,
                    Disposition::Reconciling,
                    Vec::new(),
                    diagnostics,
                    None,
                    None,
                )?;
                self.publish(checkpoint, snapshot).await?;
                Span::current().record(crate::telemetry::RECONCILE_OUTCOME, "waiting");
                Ok(Some(retry.after))
            }
        }
    }

    async fn persist_plan(
        &self,
        checkpoint: &Checkpoint<C::Desired>,
        status: PlanStatus,
        proposal: &crate::PlanProposal<C::Plan>,
    ) -> Result<PlanReference, RuntimeError> {
        artifacts::persist(
            &self.config.state_dir,
            self.config.plan_store.as_ref(),
            PlanIdentity {
                connector: self.connector.name(),
                graph: checkpoint.slice.graph_id,
                generation: checkpoint.slice.generation,
                sequence: checkpoint.slice.sequence,
            },
            status,
            proposal,
        )
        .await
    }

    async fn handle_apply(
        &self,
        checkpoint: &mut Checkpoint<C::Desired>,
        _context: PassContext<'_>,
        outcome: ApplyOutcome,
    ) -> Result<Option<Duration>, RuntimeError> {
        match outcome {
            ApplyOutcome::Ready {
                outputs,
                diagnostics,
                publication,
            } => {
                checkpoint.plan = None;
                let publication_id = self.connector.publication_id(&checkpoint.slice, &outputs);
                let snapshot = report::build(
                    &checkpoint.slice,
                    Disposition::Ready,
                    outputs,
                    diagnostics,
                    publication,
                    publication_id,
                )?;
                self.publish(checkpoint, snapshot).await?;
                Span::current().record(crate::telemetry::RECONCILE_OUTCOME, "ready");
                Ok(None)
            }
            ApplyOutcome::Progress(diagnostics) | ApplyOutcome::Stale(diagnostics) => {
                checkpoint.plan = None;
                let snapshot = report::build(
                    &checkpoint.slice,
                    Disposition::Reconciling,
                    Vec::new(),
                    diagnostics,
                    None,
                    None,
                )?;
                self.publish(checkpoint, snapshot).await?;
                Span::current().record(crate::telemetry::RECONCILE_OUTCOME, "progress");
                Ok(Some(Duration::ZERO))
            }
            ApplyOutcome::Failed(diagnostics) => {
                checkpoint.plan = None;
                let snapshot = report::build(
                    &checkpoint.slice,
                    Disposition::Failed,
                    Vec::new(),
                    diagnostics,
                    None,
                    None,
                )?;
                self.publish(checkpoint, snapshot).await?;
                Span::current().record(crate::telemetry::RECONCILE_OUTCOME, "failed");
                Ok(None)
            }
            ApplyOutcome::Waiting { diagnostics, retry } => {
                let snapshot = report::build(
                    &checkpoint.slice,
                    Disposition::Reconciling,
                    Vec::new(),
                    diagnostics,
                    None,
                    None,
                )?;
                self.publish(checkpoint, snapshot).await?;
                Span::current().record(crate::telemetry::RECONCILE_OUTCOME, "waiting");
                Ok(Some(retry.after))
            }
        }
    }

    async fn publish(
        &self,
        checkpoint: &mut Checkpoint<C::Desired>,
        snapshot: ReportSnapshot,
    ) -> Result<(), RuntimeError> {
        checkpoint.last_report = Some(snapshot.clone());
        self.save(checkpoint)?;
        self.deliver(&snapshot).await
    }

    async fn deliver(&self, snapshot: &ReportSnapshot) -> Result<(), RuntimeError> {
        let mut last = None;
        for (attempt, delay) in [0_u64, 1, 2].into_iter().enumerate() {
            if delay > 0 {
                tokio::time::sleep(Duration::from_secs(delay)).await;
            }
            match self.callback.report(snapshot.request()).await {
                Ok(()) => {
                    Span::current().record(crate::telemetry::REPORT_ATTEMPT_COUNT, attempt + 1);
                    return Ok(());
                }
                Err(error) => last = Some(error),
            }
        }
        Err(RuntimeError::Callback(
            last.map(|error| error.to_string())
                .unwrap_or_else(|| "report retry loop did not run".into()),
        ))
    }

    async fn schedule(self: &Arc<Self>, graph_id: [u8; 16], delay: Duration) {
        let spawn = {
            let mut scheduler = self.scheduler.lock().await;
            let state = scheduler.entry(graph_id).or_default();
            state.requested = true;
            if !state.running || delay < state.delay {
                state.delay = delay;
            }
            if state.running {
                false
            } else {
                state.running = true;
                true
            }
        };
        if spawn {
            let runtime = Arc::clone(self);
            tokio::spawn(async move { runtime.run_queue(graph_id).await });
        }
    }

    async fn run_queue(self: Arc<Self>, graph_id: [u8; 16]) {
        loop {
            let delay = {
                let mut scheduler = self.scheduler.lock().await;
                let state = scheduler.entry(graph_id).or_default();
                if !state.requested {
                    state.running = false;
                    return;
                }
                state.requested = false;
                let delay = state.delay;
                state.delay = Duration::MAX;
                delay
            };
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
            let retry = match self.reconcile_once(graph_id).await {
                Ok(retry) => retry,
                Err(_) => Some(self.config.failure_retry),
            };
            if let Some(delay) = retry {
                let mut scheduler = self.scheduler.lock().await;
                let state = scheduler.entry(graph_id).or_default();
                state.requested = true;
                state.delay = state.delay.min(delay);
            }
        }
    }

    async fn graph_lock(&self, graph_id: [u8; 16]) -> Arc<Mutex<()>> {
        if let Some(lock) = self.graph_locks.read().await.get(&graph_id) {
            return Arc::clone(lock);
        }
        Arc::clone(
            self.graph_locks
                .write()
                .await
                .entry(graph_id)
                .or_insert_with(|| Arc::new(Mutex::new(()))),
        )
    }

    async fn effect_lock(&self, key: String) -> Arc<Mutex<()>> {
        if let Some(lock) = self.effect_locks.read().await.get(&key) {
            return Arc::clone(lock);
        }
        Arc::clone(
            self.effect_locks
                .write()
                .await
                .entry(key)
                .or_insert_with(|| Arc::new(Mutex::new(()))),
        )
    }

    fn state_path(&self, graph_id: [u8; 16]) -> PathBuf {
        self.config
            .state_dir
            .join("graphs")
            .join(format!("{}.json", hex::encode(graph_id)))
    }

    fn load(&self, graph_id: [u8; 16]) -> Result<Option<Checkpoint<C::Desired>>, RuntimeError> {
        let path = self.state_path(graph_id);
        match fs::read(&path) {
            Ok(bytes) => serde_json::from_slice(&bytes)
                .map(Some)
                .map_err(RuntimeError::state),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(error) => Err(RuntimeError::state(error)),
        }
    }

    fn load_path(&self, path: &PathBuf) -> Result<Checkpoint<C::Desired>, RuntimeError> {
        let bytes = fs::read(path).map_err(RuntimeError::state)?;
        serde_json::from_slice(&bytes).map_err(RuntimeError::state)
    }

    fn save(&self, checkpoint: &Checkpoint<C::Desired>) -> Result<(), RuntimeError> {
        let path = self.state_path(checkpoint.slice.graph_id);
        let bytes = serde_json::to_vec_pretty(checkpoint).map_err(RuntimeError::state)?;
        artifacts::atomic_write(&path, &bytes)
    }
}

fn scope_name(scope: &ConcurrencyScope) -> &'static str {
    match scope {
        ConcurrencyScope::Graph => "graph",
        ConcurrencyScope::Connector => "connector",
        ConcurrencyScope::Key(_) => "key",
    }
}
