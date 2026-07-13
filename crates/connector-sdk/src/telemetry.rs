//! Stable wide-event attribute registry for all connector runtimes.

/// Raw graph UUID rendered as lowercase hexadecimal.
pub const GRAPH_ID: &str = "soter.henosis.graph.id";
/// Desired graph generation rendered as a string ID.
pub const GRAPH_GENERATION: &str = "soter.henosis.graph.generation";
/// Exact materialized slice sequence rendered as a string ID.
pub const SLICE_SEQUENCE: &str = "soter.henosis.slice.sequence";
/// Connector registry key.
pub const CONNECTOR_NAME: &str = "soter.henosis.connector.name";
/// Number of components in the complete slice.
pub const COMPONENT_COUNT: &str = "soter.henosis.slice.component_count";
/// Bounded lifecycle phase.
pub const RECONCILE_PHASE: &str = "soter.henosis.reconcile.phase";
/// Bounded pass outcome.
pub const RECONCILE_OUTCOME: &str = "soter.henosis.reconcile.outcome";
/// SDK-generated immutable private-plan digest.
pub const PLAN_ID: &str = "soter.henosis.plan.id";
/// Number of callback attempts for the report snapshot.
pub const REPORT_ATTEMPT_COUNT: &str = "soter.henosis.report.attempt_count";
/// Bounded effect serialization scope (`graph`, `connector`, `key`).
pub const CONCURRENCY_SCOPE: &str = "soter.henosis.reconcile.concurrency_scope";
