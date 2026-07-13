//! The target-owned connector surface.

use std::time::Duration;

use serde::Deserialize;
use serde::Serialize;

use crate::Approved;
use crate::ContractError;
use crate::PlanProposal;
use crate::TargetSlice;

/// One structured, safe diagnostic returned by target lifecycle code.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Diagnostic {
    /// Stable namespaced classification.
    pub code: String,
    /// Canonical safe detail; provider evidence may be verbatim.
    pub message: String,
    /// Severity interpreted by core.
    pub severity: DiagnosticSeverity,
    /// Optional component scope.
    pub component_spec_hash: Option<[u8; 32]>,
    /// Optional RFC 6901 pointer.
    pub pointer: Option<String>,
    /// Optional actionable guidance.
    pub help: Option<String>,
    /// Optional lossless producer/consumer contract evidence.
    pub contract_failure: Option<ContractFailureDetail>,
}

/// Lossless producer/consumer contract evidence.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct ContractFailureDetail {
    pub consumer: String,
    pub producer: String,
    pub pinned_sha: String,
    pub resolved_sha: String,
    pub outputs_schema_at_pinned_json: Vec<u8>,
    pub outputs_schema_at_resolved_json: Vec<u8>,
    pub consumed_paths: Vec<String>,
    pub kind: ContractFailureKind,
    pub excerpt: String,
    pub source_url: String,
}

/// Renderer stage that rejected a producer/consumer contract.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum ContractFailureKind {
    Compile,
    Render,
    Validate,
    Resolve,
}

/// Public diagnostic severity without exposing contract-generated enums.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum DiagnosticSeverity {
    /// Progress or waiting information.
    Info,
    /// Recoverable undesired state.
    Warning,
    /// Terminal target or authoring failure.
    Error,
}

impl Diagnostic {
    /// Construct a terminal diagnostic.
    pub fn error(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(code, message, DiagnosticSeverity::Error)
    }

    /// Construct progress information.
    pub fn info(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(code, message, DiagnosticSeverity::Info)
    }

    /// Construct a recoverable warning.
    pub fn warning(code: impl Into<String>, message: impl Into<String>) -> Self {
        Self::new(code, message, DiagnosticSeverity::Warning)
    }

    fn new(
        code: impl Into<String>,
        message: impl Into<String>,
        severity: DiagnosticSeverity,
    ) -> Self {
        Self {
            code: code.into(),
            message: message.into(),
            severity,
            component_spec_hash: None,
            pointer: None,
            help: None,
            contract_failure: None,
        }
    }

    /// Attach one component scope.
    pub fn component(mut self, hash: [u8; 32]) -> Self {
        self.component_spec_hash = Some(hash);
        self
    }

    /// Attach an RFC 6901 context pointer.
    pub fn pointer(mut self, pointer: impl Into<String>) -> Self {
        self.pointer = Some(pointer.into());
        self
    }

    /// Attach actionable guidance.
    pub fn help(mut self, help: impl Into<String>) -> Self {
        self.help = Some(help.into());
        self
    }

    /// Attach lossless producer/consumer contract evidence.
    pub fn contract_failure(mut self, detail: ContractFailureDetail) -> Self {
        self.contract_failure = Some(detail);
        self
    }
}

/// One complete, non-secret component output.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Output {
    /// Producing current component hash.
    pub component_spec_hash: [u8; 32],
    /// JSON value; the runtime canonicalizes and validates it.
    pub values: serde_json::Value,
}

/// Target-native evidence attached to a READY report.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Publication {
    /// Native immutable revision or observation digest.
    pub revision: String,
    /// Resolvable safe evidence URI.
    pub uri: String,
}

/// Retry request returned by target lifecycle code.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct Retry {
    /// Minimum delay before the next level-triggered pass.
    pub after: Duration,
}

impl Retry {
    /// Retry immediately, still coalesced by the keyed scheduler.
    pub const fn immediate() -> Self {
        Self {
            after: Duration::ZERO,
        }
    }

    /// Retry after a target-selected delay.
    pub const fn after(after: Duration) -> Self {
        Self { after }
    }
}

/// Connector-selected effect serialization scope.
#[derive(Clone, Debug, Eq, Hash, PartialEq)]
pub enum ConcurrencyScope {
    /// The runtime's graph lock is sufficient.
    Graph,
    /// Every target effect for this connector is serialized.
    Connector,
    /// Serialize all graphs sharing a target-defined key.
    Key(String),
}

/// Immutable identity available to every pass, without mutable runtime state.
#[derive(Clone, Copy, Debug)]
pub struct PassContext<'a> {
    /// Connector registry key.
    pub connector: &'a str,
    /// Graph UUID bytes.
    pub graph_id: [u8; 16],
    /// Desired generation.
    pub generation: u64,
    /// Exact accepted materialization.
    pub sequence: u64,
    /// Stable idempotency identity for the pass.
    pub idempotency_key: &'a str,
}

/// Immutable retirement identity.
#[derive(Clone, Copy, Debug)]
pub struct RetireContext<'a> {
    /// Connector registry key.
    pub connector: &'a str,
    /// Graph UUID bytes.
    pub graph_id: [u8; 16],
    /// Retiring generation.
    pub generation: u64,
    /// Core retirement sequence.
    pub sequence: u64,
}

/// Result of planning against fresh observation.
pub enum PlanOutcome<P> {
    /// The exact level is converged and has complete outputs. The no-op plan is
    /// still appended before READY is reported.
    Ready {
        /// Durable explicit plan for this observation.
        proposal: PlanProposal<P>,
        /// One output for every current component, or none for an empty slice.
        outputs: Vec<Output>,
        /// Non-error diagnostics that accompany readiness.
        diagnostics: Vec<Diagnostic>,
        /// Target-native evidence; absent only for an empty non-publishing
        /// slice.
        publication: Option<Publication>,
    },
    /// Persist this private plan and its redacted views before apply.
    Apply(PlanProposal<P>),
    /// Desired state is terminally invalid or target rejected the proposal.
    /// The failed plan remains reviewable and durable.
    Failed {
        /// Durable explicit failed plan.
        proposal: PlanProposal<P>,
        /// Stable failure diagnostics.
        diagnostics: Vec<Diagnostic>,
    },
    /// No mutation was attempted; retry from fresh truth. Blockers and unknowns
    /// are carried by the durable plan proposal.
    Waiting {
        /// Durable explicit blocked plan.
        proposal: PlanProposal<P>,
        /// Safe progress diagnostics.
        diagnostics: Vec<Diagnostic>,
        /// Target-selected wake policy.
        retry: Retry,
    },
}

/// Result of applying one SDK-approved immutable plan.
pub enum ApplyOutcome {
    /// The complete approved plan reached READY, including apply-time outputs.
    Ready {
        /// One output for every current component, or none for an empty slice.
        outputs: Vec<Output>,
        /// Non-error diagnostics that accompany readiness.
        diagnostics: Vec<Diagnostic>,
        /// Target-native evidence.
        publication: Option<Publication>,
    },
    /// One effect reached its postcondition; re-observe immediately.
    Progress(Vec<Diagnostic>),
    /// A freshness fence changed without mutation; replan immediately.
    Stale(Vec<Diagnostic>),
    /// Target rejected the exact operation terminally.
    Failed(Vec<Diagnostic>),
    /// Outcome is safely retryable from the approved plan/current truth.
    Waiting {
        /// Safe progress diagnostics.
        diagnostics: Vec<Diagnostic>,
        /// Target-selected wake policy.
        retry: Retry,
    },
}

/// Connector-owned retirement result.
pub enum RetireOutcome {
    /// Native objects were absent or deleted.
    Absent,
    /// Ownership was released while native objects remain by policy.
    Orphaned,
    /// Retirement cannot proceed yet.
    Waiting(Retry),
    /// Retirement is rejected by explicit target policy.
    Blocked(Vec<Diagnostic>),
}

/// Atomic report disposition derived by the runtime.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Disposition {
    /// More passes are required.
    Reconciling,
    /// Target-defined readiness was re-observed.
    Ready,
    /// The current desired level failed terminally.
    Failed,
}

/// The only interface a connector author implements.
#[async_trait::async_trait]
pub trait Connector: Send + Sync + 'static {
    /// Connector-owned desired domain model.
    type Desired: Clone + Send + Sync + Serialize + for<'de> Deserialize<'de> + 'static;
    /// Fresh target observation.
    type Observation: Send + Sync + 'static;
    /// Private executable plan persisted and integrity-checked by the runtime.
    type Plan: Clone + Send + Sync + Serialize + for<'de> Deserialize<'de> + 'static;

    /// Registry key used by core.
    fn name(&self) -> &'static str;

    /// Decode target-specific context and whole-slice invariants.
    fn decode(&self, slice: &TargetSlice) -> Result<Self::Desired, ContractError>;

    /// Validate a newly decoded level against the retained accepted level.
    fn validate_transition(
        &self,
        _previous_slice: &TargetSlice,
        _previous_desired: &Self::Desired,
        _next_slice: &TargetSlice,
        _next_desired: &Self::Desired,
    ) -> Result<(), ContractError> {
        Ok(())
    }

    /// Carry connector-owned transition context into the accepted desired
    /// level. The default preserves validation-only behavior; connectors that
    /// must plan removals can annotate `next_desired` from retained state.
    fn prepare_transition(
        &self,
        previous_slice: &TargetSlice,
        previous_desired: &Self::Desired,
        next_slice: &TargetSlice,
        next_desired: &mut Self::Desired,
    ) -> Result<(), ContractError> {
        self.validate_transition(previous_slice, previous_desired, next_slice, next_desired)
    }

    /// Declare the native serialization scope explicitly.
    fn concurrency_scope(&self, desired: &Self::Desired) -> ConcurrencyScope;

    /// Derive the stable publication identity for one complete READY level.
    /// Connectors with an established producer contract may override the SDK
    /// default while retaining SDK-owned report construction and replay.
    fn publication_id(&self, slice: &TargetSlice, outputs: &[Output]) -> Option<[u8; 16]> {
        crate::default_publication_id(slice, outputs)
    }

    /// Observe every target fact that can affect planning/readiness.
    async fn observe(
        &self,
        context: PassContext<'_>,
        desired: &Self::Desired,
    ) -> Result<Self::Observation, PlanOutcome<Self::Plan>>;

    /// Derive an immutable proposal or prove READY from fresh truth.
    async fn plan(
        &self,
        context: PassContext<'_>,
        desired: &Self::Desired,
        observed: &Self::Observation,
    ) -> PlanOutcome<Self::Plan>;

    /// Apply at most one target-defined effect from an approved plan.
    async fn apply(
        &self,
        context: PassContext<'_>,
        desired: &Self::Desired,
        plan: &Approved<Self::Plan>,
    ) -> ApplyOutcome;

    /// Delete, release, orphan, wait, or block according to target policy.
    async fn retire(
        &self,
        context: RetireContext<'_>,
        desired: Option<&Self::Desired>,
    ) -> RetireOutcome;
}
