//! Shared wire parsing and canonical materialization.

use std::collections::BTreeSet;

use buffa::Message as _;
use buffa::MessageView as _;
use henosis_proto::proto::henosis::v1::GraphSlice;
use henosis_proto::proto::henosis::v1::ReconcileSliceRequestView;
use henosis_proto::proto::henosis::v1::RegisteredComponentSpecView;
use serde::Deserialize;
use serde::Serialize;
use thiserror::Error;

/// A validated complete materialized level, before target-specific decoding.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct TargetSlice {
    /// Raw graph UUID bytes.
    pub graph_id: [u8; 16],
    /// Desired graph generation.
    pub generation: u64,
    /// Exact durable materialization sequence.
    pub sequence: u64,
    /// Connector registry key.
    pub connector: String,
    /// Current registered component specs, sorted by hash.
    pub components: Vec<Component>,
    /// Current-generation upstream outputs, sorted by producer hash.
    pub upstream_outputs: Vec<UpstreamOutput>,
    /// Superseded specs supplied by core for target-owned identity recovery.
    pub superseded_components: Vec<Component>,
}

/// One validated registered component.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct Component {
    /// Registered canonical spec hash.
    pub spec_hash: [u8; 32],
    /// Human-facing component name.
    pub name: String,
    /// Declared output JSON schema bytes.
    pub outputs_schema: Vec<u8>,
    /// Connector-owned opaque context bytes.
    pub connector_context: Vec<u8>,
    /// Unique declared dependency hashes.
    pub dependencies: Vec<[u8; 32]>,
}

/// One canonical upstream output level.
#[derive(Clone, Debug, Eq, PartialEq, Serialize, Deserialize)]
pub struct UpstreamOutput {
    /// Producing registered spec hash.
    pub component_spec_hash: [u8; 32],
    /// Canonical JSON bytes.
    pub values_json: Vec<u8>,
}

/// Shared-contract validation failure.
#[derive(Clone, Debug, Error, Eq, PartialEq)]
#[error("{message}")]
pub struct ContractError {
    message: String,
}

impl ContractError {
    /// Construct a target-specific decode error at the same request boundary.
    pub fn target(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
        }
    }
}

impl TargetSlice {
    /// Validate a borrowed push request.
    pub fn from_request(
        connector: &str,
        request: &ReconcileSliceRequestView<'_>,
    ) -> Result<Self, ContractError> {
        let slice = request
            .slice
            .as_option()
            .ok_or_else(|| invalid("slice is required"))?;
        Self::from_view(connector, slice, &request.superseded_components)
    }

    /// Validate an exact level fetched from core during restart recovery.
    pub fn from_recovered(connector: &str, slice: &GraphSlice) -> Result<Self, ContractError> {
        let bytes = slice.encode_to_vec();
        let view = henosis_proto::proto::henosis::v1::GraphSliceView::decode_view(&bytes)
            .map_err(|error| invalid(error.to_string()))?;
        Self::from_view(connector, &view, &[])
    }

    fn from_view<'a>(
        connector: &str,
        slice: &henosis_proto::proto::henosis::v1::GraphSliceView<'a>,
        superseded: &[RegisteredComponentSpecView<'a>],
    ) -> Result<Self, ContractError> {
        let graph_id = exact_bytes(slice.graph_id, "slice.graph_id")?;
        let generation = slice
            .generation
            .filter(|generation| *generation > 0)
            .ok_or_else(|| invalid("slice.generation must be greater than zero"))?;
        let sequence = slice
            .sequence
            .ok_or_else(|| invalid("slice.sequence is required"))?;
        if slice.connector != Some(connector) {
            return Err(invalid(format!("slice.connector must be {connector:?}")));
        }

        let mut components = slice
            .components
            .iter()
            .map(|component| parse_component(connector, component))
            .collect::<Result<Vec<_>, _>>()?;
        components.sort_by_key(|component| component.spec_hash);
        reject_duplicate_components(&components)?;

        let mut superseded_components = superseded
            .iter()
            .map(|component| parse_component(connector, component))
            .collect::<Result<Vec<_>, _>>()?;
        superseded_components.sort_by_key(|component| component.spec_hash);
        reject_duplicate_components(&superseded_components)?;

        let mut upstream_outputs = slice
            .upstream_outputs
            .iter()
            .map(|output| {
                let component_spec_hash = exact_bytes(
                    output.component_spec_hash,
                    "slice.upstream_outputs.component_spec_hash",
                )?;
                let value = serde_json::from_slice::<serde_json::Value>(
                    output.values_json.unwrap_or_default(),
                )
                .map_err(|error| {
                    invalid(format!(
                        "upstream output {} is not JSON: {error}",
                        hex::encode(component_spec_hash)
                    ))
                })?;
                let values_json = serde_json::to_vec(&value)
                    .map_err(|error| invalid(format!("canonicalize upstream output: {error}")))?;
                Ok(UpstreamOutput {
                    component_spec_hash,
                    values_json,
                })
            })
            .collect::<Result<Vec<_>, ContractError>>()?;
        upstream_outputs.sort_by_key(|output| output.component_spec_hash);
        if upstream_outputs
            .windows(2)
            .any(|pair| pair[0].component_spec_hash == pair[1].component_spec_hash)
        {
            return Err(invalid("upstream output producer hash is duplicated"));
        }

        Ok(Self {
            graph_id,
            generation,
            sequence,
            connector: connector.into(),
            components,
            upstream_outputs,
            superseded_components,
        })
    }

    /// Stable digest of all canonical desired inputs except the occurrence
    /// sequence. Used for equal-level conflict detection and republishing.
    pub fn desired_digest(&self) -> [u8; 32] {
        let mut value = self.clone();
        value.sequence = 0;
        value.superseded_components.clear();
        let bytes = serde_json::to_vec(&value).expect("validated target slice is JSON");
        *blake3::hash(&bytes).as_bytes()
    }

    /// Current component hashes in deterministic order.
    pub fn component_hashes(&self) -> impl Iterator<Item = [u8; 32]> + '_ {
        self.components.iter().map(|component| component.spec_hash)
    }
}

fn parse_component(
    connector: &str,
    component: &RegisteredComponentSpecView<'_>,
) -> Result<Component, ContractError> {
    let spec_hash = exact_bytes(component.hash, "component.hash")?;
    let fallback = hex::encode(spec_hash);
    let spec = component
        .spec
        .as_option()
        .ok_or_else(|| invalid(format!("component {fallback} has no spec body")))?;
    let canonical = spec
        .to_owned_message()
        .map_err(|error| invalid(error.to_string()))?
        .encode_to_vec();
    if blake3::hash(&canonical).as_bytes() != &spec_hash {
        return Err(invalid(format!(
            "component {fallback} hash does not match canonical spec content"
        )));
    }
    let name = spec
        .name
        .filter(|name| !name.is_empty())
        .ok_or_else(|| invalid(format!("component {fallback} has no name")))?;
    if spec.connector != Some(connector) {
        return Err(invalid(format!(
            "component {name:?} is not owned by connector {connector:?}"
        )));
    }
    let mut dependencies = BTreeSet::new();
    for dependency in spec.depends_on.iter() {
        let dependency = exact_bytes(Some(dependency), "component.spec.depends_on")?;
        if !dependencies.insert(dependency) {
            return Err(invalid(format!(
                "component {name:?} repeats a dependency hash"
            )));
        }
    }
    Ok(Component {
        spec_hash,
        name: name.into(),
        outputs_schema: spec.outputs_schema.unwrap_or_default().to_vec(),
        connector_context: spec.connector_context.unwrap_or_default().to_vec(),
        dependencies: dependencies.into_iter().collect(),
    })
}

fn reject_duplicate_components(components: &[Component]) -> Result<(), ContractError> {
    if components
        .windows(2)
        .any(|pair| pair[0].spec_hash == pair[1].spec_hash)
    {
        Err(invalid("component spec hash is duplicated"))
    } else {
        Ok(())
    }
}

fn exact_bytes<const N: usize>(
    value: Option<&[u8]>,
    field: &str,
) -> Result<[u8; N], ContractError> {
    value
        .and_then(|bytes| bytes.try_into().ok())
        .ok_or_else(|| invalid(format!("{field} must contain exactly {N} bytes")))
}

fn invalid(message: impl Into<String>) -> ContractError {
    ContractError {
        message: message.into(),
    }
}
