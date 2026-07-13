//! Authoritative S2 plan storage, local caching, and approved-plan loading.

use std::collections::BTreeMap;
use std::fs;
use std::io::Write as _;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;

use anyhow::Context as _;
use s2_sdk::S2;
use s2_sdk::S2Basin;
use s2_sdk::S2Stream;
use s2_sdk::types::AccountEndpoint;
use s2_sdk::types::AppendConditionFailed;
use s2_sdk::types::AppendInput;
use s2_sdk::types::AppendRecord;
use s2_sdk::types::AppendRecordBatch;
use s2_sdk::types::BasinEndpoint;
use s2_sdk::types::BasinName;
use s2_sdk::types::CreateStreamInput;
use s2_sdk::types::ReadFrom;
use s2_sdk::types::ReadInput;
use s2_sdk::types::ReadLimits;
use s2_sdk::types::ReadStart;
use s2_sdk::types::ReadStop;
use s2_sdk::types::S2Config;
use s2_sdk::types::S2Endpoints;
use s2_sdk::types::S2Error;
use s2_sdk::types::StreamName;
use serde::Deserialize;
use serde::Serialize;
use tempfile::NamedTempFile;
use tokio::sync::RwLock;

use crate::RuntimeError;

/// Version discriminator for the authoritative plan-stream contract.
pub const PLAN_API_VERSION: &str = "henosis.dev/connector-plan/v1";

/// Connector-supplied redacted review views for an executable plan.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct ReviewProjection {
    /// Canonical redacted machine view.
    pub json: serde_json::Value,
    /// Human review document.
    pub markdown: String,
}

/// A value that the target can only produce while applying this plan.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct UnknownSlot {
    /// RFC 6901 path in the planned result.
    pub path: String,
    /// Stable explanation of why the value is unavailable during planning.
    pub reason: String,
}

/// A required input that must be published by another component before apply.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct BlockedInput {
    /// RFC 6901 path in the connector's desired input.
    pub path: String,
    /// Producer component spec hash as lowercase hexadecimal.
    pub producer: String,
    /// Producer output name.
    pub output: String,
}

/// A connector-private plan plus review projections and honest incompleteness.
pub struct PlanProposal<P> {
    /// Private executable target plan. Blocked and failed plans may have no
    /// executable body, but they are still durable plan objects.
    pub plan: Option<P>,
    /// Redacted projections safe for reviewers.
    pub review: ReviewProjection,
    /// Values intentionally unknown until target mutation succeeds.
    pub unknown_slots: Vec<UnknownSlot>,
    /// Required upstream values that currently block apply.
    pub blocked_on_inputs: Vec<BlockedInput>,
}

impl<P> PlanProposal<P> {
    /// Construct an executable plan with no unknown or blocked fields.
    pub fn executable(plan: P, review: ReviewProjection) -> Self {
        Self {
            plan: Some(plan),
            review,
            unknown_slots: Vec::new(),
            blocked_on_inputs: Vec::new(),
        }
    }

    /// Construct a durable non-executable plan.
    pub fn declarative(review: ReviewProjection) -> Self {
        Self {
            plan: None,
            review,
            unknown_slots: Vec::new(),
            blocked_on_inputs: Vec::new(),
        }
    }
}

/// Lifecycle decision recorded with a durable plan.
#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub(crate) enum PlanStatus {
    Apply,
    Ready,
    Blocked,
    Failed,
}

/// A plan can reach `Connector::apply` only after S2 append, cache
/// verification, and extraction of an executable body by the runtime.
pub struct Approved<P> {
    plan: P,
    digest: String,
    evidence_uri: String,
}

impl<P> Approved<P> {
    /// Borrow the connector-owned private plan.
    pub fn plan(&self) -> &P {
        &self.plan
    }

    /// Content identity of the complete persisted plan payload.
    pub fn digest(&self) -> &str {
        &self.digest
    }

    /// Immutable S2 evidence location that authorized apply.
    pub fn evidence_uri(&self) -> &str {
        &self.evidence_uri
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct PlanReference {
    pub(crate) cache_path: PathBuf,
    pub(crate) digest: String,
    pub(crate) evidence_uri: String,
    pub(crate) stream: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct PlanPayload<'a, P> {
    api_version: &'static str,
    connector: &'a str,
    graph_id: String,
    generation: String,
    slice_sequence: String,
    status: PlanStatus,
    unknown_slots: &'a [UnknownSlot],
    blocked_on_inputs: &'a [BlockedInput],
    plan: &'a Option<P>,
    review: &'a ReviewProjection,
}

#[derive(Serialize, Deserialize)]
#[serde(bound(
    serialize = "P: Serialize",
    deserialize = "P: serde::de::DeserializeOwned"
))]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct PlanEnvelope<P> {
    api_version: String,
    plan_id: String,
    connector: String,
    graph_id: String,
    generation: String,
    slice_sequence: String,
    status: PlanStatus,
    unknown_slots: Vec<UnknownSlot>,
    blocked_on_inputs: Vec<BlockedInput>,
    plan: Option<P>,
    review: ReviewProjection,
}

/// Receipt returned only after the authoritative append completed.
#[derive(Clone, Debug, Eq, PartialEq)]
pub struct PlanStoreReceipt {
    /// S2-style immutable evidence URI.
    pub evidence_uri: String,
    /// Stream containing the plan record.
    pub stream: String,
}

/// Authoritative append/load boundary used by the runtime.
#[async_trait::async_trait]
pub trait PlanStore: Send + Sync + 'static {
    /// Append one complete content-addressed envelope before any target
    /// mutation.
    async fn append(
        &self,
        graph_id: [u8; 16],
        plan_id: &str,
        envelope: Vec<u8>,
    ) -> Result<PlanStoreReceipt, RuntimeError>;

    /// Recover an exact plan by digest when the local cache is absent.
    async fn load(
        &self,
        graph_id: [u8; 16],
        plan_id: &str,
        stream: &str,
    ) -> Result<Vec<u8>, RuntimeError>;
}

/// S2 coordinates for the authoritative per-graph plan streams.
#[derive(Clone, Debug)]
pub struct S2PlanStoreConfig {
    pub access_token: String,
    pub account_endpoint: String,
    pub basin_endpoint: String,
    pub basin: String,
    /// Prefix followed by `-<graph UUID hex>`.
    pub stream_prefix: String,
}

/// S2-backed plan store. It creates one stream per graph on first use.
#[derive(Clone, Debug)]
pub struct S2PlanStore {
    basin: S2Basin,
    basin_name: String,
    stream_prefix: String,
}

impl S2PlanStore {
    /// Connect to an existing S2 basin.
    pub fn connect(config: &S2PlanStoreConfig) -> anyhow::Result<Arc<Self>> {
        let endpoints = S2Endpoints::new(
            AccountEndpoint::new(&config.account_endpoint)
                .context("invalid S2 account endpoint")?,
            BasinEndpoint::new(&config.basin_endpoint).context("invalid S2 basin endpoint")?,
        )
        .context("invalid S2 endpoint configuration")?;
        let client = S2::new(S2Config::new(&config.access_token).with_endpoints(endpoints))
            .context("construct S2 client")?;
        let basin_name = config
            .basin
            .parse::<BasinName>()
            .context("invalid S2 basin name")?;
        Ok(Arc::new(Self {
            basin: client.basin(basin_name),
            basin_name: config.basin.clone(),
            stream_prefix: config.stream_prefix.clone(),
        }))
    }

    fn stream_name(&self, graph_id: [u8; 16]) -> Result<StreamName, RuntimeError> {
        format!("{}-{}", self.stream_prefix, hex::encode(graph_id))
            .parse::<StreamName>()
            .map_err(RuntimeError::state)
    }

    async fn ensure_stream(&self, name: StreamName) -> Result<S2Stream, RuntimeError> {
        match self
            .basin
            .create_stream(CreateStreamInput::new(name.clone()))
            .await
        {
            Ok(_) => {}
            Err(S2Error::Server(response))
                if response.code.to_ascii_lowercase().contains("already")
                    || response.message.to_ascii_lowercase().contains("already") => {}
            Err(error) => return Err(RuntimeError::state(error)),
        }
        Ok(self.basin.stream(name))
    }
}

#[async_trait::async_trait]
impl PlanStore for S2PlanStore {
    async fn append(
        &self,
        graph_id: [u8; 16],
        _plan_id: &str,
        envelope: Vec<u8>,
    ) -> Result<PlanStoreReceipt, RuntimeError> {
        let name = self.stream_name(graph_id)?;
        let stream_name = name.to_string();
        let stream = self.ensure_stream(name).await?;
        let record = AppendRecord::new(envelope).map_err(RuntimeError::state)?;
        let batch = AppendRecordBatch::try_from_iter([record]).map_err(RuntimeError::state)?;
        for _ in 0..8 {
            let tail = stream
                .check_tail()
                .await
                .map_err(RuntimeError::state)?
                .seq_num;
            match stream
                .append(AppendInput::new(batch.clone()).with_match_seq_num(tail))
                .await
            {
                Ok(ack) => {
                    return Ok(PlanStoreReceipt {
                        evidence_uri: format!(
                            "s2://{}/{stream_name}@{}",
                            self.basin_name, ack.start.seq_num
                        ),
                        stream: stream_name,
                    });
                }
                Err(S2Error::AppendConditionFailed(AppendConditionFailed::SeqNumMismatch(_))) => {}
                Err(error) => return Err(RuntimeError::state(error)),
            }
        }
        Err(RuntimeError::State(
            "S2 plan stream kept advancing during append".into(),
        ))
    }

    async fn load(
        &self,
        graph_id: [u8; 16],
        plan_id: &str,
        stream_name: &str,
    ) -> Result<Vec<u8>, RuntimeError> {
        let expected = self.stream_name(graph_id)?.to_string();
        if expected != stream_name {
            return Err(RuntimeError::State(
                "plan reference stream does not match graph stream".into(),
            ));
        }
        let name = stream_name
            .parse::<StreamName>()
            .map_err(RuntimeError::state)?;
        let stream = self.basin.stream(name);
        let tail = stream
            .check_tail()
            .await
            .map_err(RuntimeError::state)?
            .seq_num;
        let mut next = 0;
        while next < tail {
            let records = stream
                .read(
                    ReadInput::new()
                        .with_start(ReadStart::new().with_from(ReadFrom::SeqNum(next)))
                        .with_stop(ReadStop::new().with_limits(ReadLimits::new().with_count(1_000)))
                        .with_ignore_command_records(true),
                )
                .await
                .map_err(RuntimeError::state)?;
            if records.records.is_empty() {
                return Err(RuntimeError::State(
                    "S2 plan stream returned an empty batch before its tail".into(),
                ));
            }
            for record in records.records {
                next = record.seq_num.saturating_add(1);
                let value: serde_json::Value =
                    serde_json::from_slice(&record.body).map_err(RuntimeError::state)?;
                if value.get("planId").and_then(serde_json::Value::as_str) == Some(plan_id) {
                    return Ok(record.body.to_vec());
                }
            }
        }
        Err(RuntimeError::State(format!(
            "plan {plan_id} is absent from authoritative S2 stream"
        )))
    }
}

/// Deterministic in-memory authoritative store for conformance and consumers'
/// black-box tests. Production services should use [`S2PlanStore`].
#[derive(Clone, Debug, Default)]
pub struct MemoryPlanStore {
    records: Arc<RwLock<BTreeMap<String, Vec<Vec<u8>>>>>,
}

impl MemoryPlanStore {
    /// Construct an empty authoritative test store.
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Return every raw envelope for one graph in append order.
    pub async fn records(&self, graph_id: [u8; 16]) -> Vec<Vec<u8>> {
        self.records
            .read()
            .await
            .get(&Self::stream_name(graph_id))
            .cloned()
            .unwrap_or_default()
    }

    fn stream_name(graph_id: [u8; 16]) -> String {
        format!("memory-plan-{}", hex::encode(graph_id))
    }
}

#[async_trait::async_trait]
impl PlanStore for MemoryPlanStore {
    async fn append(
        &self,
        graph_id: [u8; 16],
        _plan_id: &str,
        envelope: Vec<u8>,
    ) -> Result<PlanStoreReceipt, RuntimeError> {
        let stream = Self::stream_name(graph_id);
        let mut records = self.records.write().await;
        let entries = records.entry(stream.clone()).or_default();
        let sequence = entries.len();
        entries.push(envelope);
        Ok(PlanStoreReceipt {
            evidence_uri: format!("memory://{stream}@{sequence}"),
            stream,
        })
    }

    async fn load(
        &self,
        graph_id: [u8; 16],
        plan_id: &str,
        stream: &str,
    ) -> Result<Vec<u8>, RuntimeError> {
        if Self::stream_name(graph_id) != stream {
            return Err(RuntimeError::State(
                "memory plan reference stream does not match graph".into(),
            ));
        }
        let records = self.records.read().await;
        for record in records.get(stream).into_iter().flatten() {
            let value: serde_json::Value =
                serde_json::from_slice(record).map_err(RuntimeError::state)?;
            if value.get("planId").and_then(serde_json::Value::as_str) == Some(plan_id) {
                return Ok(record.clone());
            }
        }
        Err(RuntimeError::State(format!(
            "plan {plan_id} is absent from memory store"
        )))
    }
}

pub(crate) struct PlanIdentity<'a> {
    pub(crate) connector: &'a str,
    pub(crate) graph: [u8; 16],
    pub(crate) generation: u64,
    pub(crate) sequence: u64,
}

pub(crate) async fn persist<P: Serialize + Clone>(
    root: &Path,
    store: &dyn PlanStore,
    identity: PlanIdentity<'_>,
    status: PlanStatus,
    proposal: &PlanProposal<P>,
) -> Result<PlanReference, RuntimeError> {
    let payload = PlanPayload {
        api_version: PLAN_API_VERSION,
        connector: identity.connector,
        graph_id: hex::encode(identity.graph),
        generation: identity.generation.to_string(),
        slice_sequence: identity.sequence.to_string(),
        status,
        unknown_slots: &proposal.unknown_slots,
        blocked_on_inputs: &proposal.blocked_on_inputs,
        plan: &proposal.plan,
        review: &proposal.review,
    };
    let payload_bytes = serde_json::to_vec(&payload).map_err(RuntimeError::state)?;
    let digest = format!(
        "blake3:{}",
        hex::encode(blake3::hash(&payload_bytes).as_bytes())
    );
    let envelope = PlanEnvelope {
        api_version: PLAN_API_VERSION.into(),
        plan_id: digest.clone(),
        connector: identity.connector.into(),
        graph_id: hex::encode(identity.graph),
        generation: identity.generation.to_string(),
        slice_sequence: identity.sequence.to_string(),
        status,
        unknown_slots: proposal.unknown_slots.clone(),
        blocked_on_inputs: proposal.blocked_on_inputs.clone(),
        plan: proposal.plan.clone(),
        review: proposal.review.clone(),
    };
    let envelope_bytes = serde_json::to_vec(&envelope).map_err(RuntimeError::state)?;

    // S2 is authoritative: append first. Local bytes are only a recoverable cache.
    let receipt = store
        .append(identity.graph, &digest, envelope_bytes.clone())
        .await?;
    let cache_dir = root.join("plans");
    fs::create_dir_all(&cache_dir).map_err(RuntimeError::state)?;
    let cache_path = cache_dir.join(format!("{}.json", digest.replace(':', "-")));
    atomic_write(&cache_path, &envelope_bytes)?;
    Ok(PlanReference {
        cache_path,
        digest,
        evidence_uri: receipt.evidence_uri,
        stream: receipt.stream,
    })
}

pub(crate) async fn load<P>(
    root: &Path,
    store: &dyn PlanStore,
    graph: [u8; 16],
    reference: &PlanReference,
) -> Result<Approved<P>, RuntimeError>
where
    P: for<'de> Deserialize<'de> + Serialize,
{
    let bytes = match fs::read(&reference.cache_path) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            let bytes = store
                .load(graph, &reference.digest, &reference.stream)
                .await?;
            let cache_dir = root.join("plans");
            fs::create_dir_all(&cache_dir).map_err(RuntimeError::state)?;
            atomic_write(&reference.cache_path, &bytes)?;
            bytes
        }
        Err(error) => return Err(RuntimeError::state(error)),
    };
    let envelope: PlanEnvelope<P> = serde_json::from_slice(&bytes).map_err(RuntimeError::state)?;
    if envelope.api_version != PLAN_API_VERSION || envelope.plan_id != reference.digest {
        return Err(RuntimeError::State(
            "cached plan identity does not match checkpoint".into(),
        ));
    }
    let payload = PlanPayload {
        api_version: PLAN_API_VERSION,
        connector: &envelope.connector,
        graph_id: envelope.graph_id.clone(),
        generation: envelope.generation.clone(),
        slice_sequence: envelope.slice_sequence.clone(),
        status: envelope.status,
        unknown_slots: &envelope.unknown_slots,
        blocked_on_inputs: &envelope.blocked_on_inputs,
        plan: &envelope.plan,
        review: &envelope.review,
    };
    let payload_bytes = serde_json::to_vec(&payload).map_err(RuntimeError::state)?;
    let actual = format!(
        "blake3:{}",
        hex::encode(blake3::hash(&payload_bytes).as_bytes())
    );
    if actual != reference.digest {
        return Err(RuntimeError::State(
            "cached plan digest does not match checkpoint".into(),
        ));
    }
    let plan = envelope
        .plan
        .ok_or_else(|| RuntimeError::State("non-executable plan was scheduled for apply".into()))?;
    Ok(Approved {
        plan,
        digest: reference.digest.clone(),
        evidence_uri: reference.evidence_uri.clone(),
    })
}

pub(crate) fn atomic_write(path: &Path, bytes: &[u8]) -> Result<(), RuntimeError> {
    let parent = path
        .parent()
        .ok_or_else(|| RuntimeError::State("durable path has no parent".into()))?;
    let mut temporary = NamedTempFile::new_in(parent).map_err(RuntimeError::state)?;
    temporary.write_all(bytes).map_err(RuntimeError::state)?;
    temporary
        .as_file_mut()
        .sync_all()
        .map_err(RuntimeError::state)?;
    temporary
        .persist(path)
        .map_err(|error| RuntimeError::state(error.error))?;
    fs::File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(RuntimeError::state)
}
