//! Henosis connector lifecycle without connector-authored controller plumbing.
//!
//! A connector owns target semantics: decoding its context, observing truth,
//! planning, applying an approved immutable plan, and retiring native state.
//! This crate owns the push contract, durable levels, scheduling, report
//! construction and delivery, publication identity, retries, and serving.

mod artifacts;
mod callback;
mod contract;
mod lifecycle;
mod report;
mod runtime;
mod server;
pub mod telemetry;

pub use artifacts::Approved;
pub use artifacts::BlockedInput;
pub use artifacts::MemoryPlanStore;
pub use artifacts::PLAN_API_VERSION;
pub use artifacts::PlanProposal;
pub use artifacts::PlanStore;
pub use artifacts::PlanStoreReceipt;
pub use artifacts::ReviewProjection;
pub use artifacts::S2PlanStore;
pub use artifacts::S2PlanStoreConfig;
pub use artifacts::UnknownSlot;
pub use callback::Callback;
pub use callback::CallbackError;
pub use callback::CoreCallback;
pub use contract::Component;
pub use contract::ContractError;
pub use contract::TargetSlice;
pub use contract::UpstreamOutput;
pub use lifecycle::ApplyOutcome;
pub use lifecycle::ConcurrencyScope;
pub use lifecycle::Connector;
pub use lifecycle::ContractFailureDetail;
pub use lifecycle::ContractFailureKind;
pub use lifecycle::Diagnostic;
pub use lifecycle::DiagnosticSeverity;
pub use lifecycle::Disposition;
pub use lifecycle::Output;
pub use lifecycle::PassContext;
pub use lifecycle::PlanOutcome;
pub use lifecycle::Publication;
pub use lifecycle::RetireContext;
pub use lifecycle::RetireOutcome;
pub use lifecycle::Retry;
pub use report::default_publication_id;
pub use runtime::Runtime;
pub use runtime::RuntimeConfig;
pub use runtime::RuntimeError;
pub use server::ServeConfig;
pub use server::serve;

/// The only core-contract dependency connector authors need. Re-exporting it
/// makes this crate the ecosystem's single re-lock point when core changes.
pub use henosis_proto;
