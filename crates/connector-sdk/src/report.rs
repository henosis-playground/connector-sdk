//! Complete report construction, validation, and stable identities.

use std::collections::BTreeSet;

use henosis_proto::proto::henosis::v1::ComponentDisposition;
use henosis_proto::proto::henosis::v1::ComponentDispositionKind;
use henosis_proto::proto::henosis::v1::ComponentOutputs;
use henosis_proto::proto::henosis::v1::ContractFailureDetail as WireContractFailureDetail;
use henosis_proto::proto::henosis::v1::ContractFailureKind as WireContractFailureKind;
use henosis_proto::proto::henosis::v1::Diagnostic as WireDiagnostic;
use henosis_proto::proto::henosis::v1::DiagnosticSeverity as WireSeverity;
use henosis_proto::proto::henosis::v1::PublicationEvidence;
use henosis_proto::proto::henosis::v1::ReportSliceRequest;
use henosis_proto::proto::henosis::v1::SliceReport;
use serde::Deserialize;
use serde::Serialize;
use uuid::Uuid;

use crate::Diagnostic;
use crate::Disposition;
use crate::Output;
use crate::Publication;
use crate::RuntimeError;
use crate::TargetSlice;

const PUBLICATION_NAMESPACE: Uuid = Uuid::from_bytes([
    0x2f, 0x6e, 0xd4, 0xc5, 0xf4, 0x52, 0x59, 0x6b, 0x92, 0xc9, 0x7d, 0x6a, 0xab, 0x37, 0xc8, 0xd1,
]);

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct ReportSnapshot {
    pub(crate) request_id: Vec<u8>,
    pub(crate) publication_id: Option<Vec<u8>>,
    pub(crate) report: SliceReport,
    pub(crate) terminal: bool,
}

impl ReportSnapshot {
    pub(crate) fn is_ready(&self) -> bool {
        !self.report.dispositions.is_empty()
            && self.report.dispositions.iter().all(|item| {
                item.kind
                    .as_ref()
                    .is_some_and(|kind| kind.to_i32() == ComponentDispositionKind::Ready as i32)
            })
    }

    pub(crate) fn request(&self) -> ReportSliceRequest {
        ReportSliceRequest {
            request_id: Some(self.request_id.clone()),
            publication_id: self.publication_id.clone(),
            report: buffa::MessageField::some(self.report.clone()),
            ..Default::default()
        }
    }
}

pub(crate) fn build(
    slice: &TargetSlice,
    disposition: Disposition,
    outputs: Vec<Output>,
    diagnostics: Vec<Diagnostic>,
    publication: Option<Publication>,
    publication_id: Option<[u8; 16]>,
) -> Result<ReportSnapshot, RuntimeError> {
    if disposition != Disposition::Ready && !outputs.is_empty() {
        return Err(RuntimeError::State(
            "only READY reports may contain outputs".into(),
        ));
    }
    if disposition == Disposition::Ready {
        validate_complete_outputs(slice, &outputs)?;
        if diagnostics
            .iter()
            .any(|diagnostic| diagnostic.severity == crate::DiagnosticSeverity::Error)
        {
            return Err(RuntimeError::State(
                "READY report cannot contain error diagnostics".into(),
            ));
        }
        match (slice.components.is_empty(), publication.is_some()) {
            (true, true) => {
                return Err(RuntimeError::State(
                    "empty READY slice must be non-publishing".into(),
                ));
            }
            (false, false) => {
                return Err(RuntimeError::State(
                    "non-empty READY report requires publication evidence".into(),
                ));
            }
            _ => {}
        }
    }

    let kind = match disposition {
        Disposition::Reconciling => ComponentDispositionKind::Reconciling,
        Disposition::Ready => ComponentDispositionKind::Ready,
        Disposition::Failed => ComponentDispositionKind::Failed,
    };
    let dispositions = slice
        .component_hashes()
        .map(|hash| {
            ComponentDisposition::default()
                .with_component_spec_hash(hash.to_vec())
                .with_kind(kind)
        })
        .collect();
    let mut wire_outputs = outputs
        .into_iter()
        .map(|output| {
            let values_json = serde_json::to_vec(&output.values).map_err(RuntimeError::state)?;
            Ok(ComponentOutputs::default()
                .with_component_spec_hash(output.component_spec_hash.to_vec())
                .with_values_json(values_json))
        })
        .collect::<Result<Vec<_>, RuntimeError>>()?;
    wire_outputs.sort_by_key(|output| output.component_spec_hash.clone());
    let publication = publication.map(|evidence| {
        PublicationEvidence::default()
            .with_revision(evidence.revision)
            .with_uri(evidence.uri)
    });
    let mut report = SliceReport {
        graph_id: Some(slice.graph_id.to_vec()),
        generation: Some(slice.generation),
        connector: Some(slice.connector.clone()),
        dispositions,
        outputs: wire_outputs,
        diagnostics: diagnostics.into_iter().map(wire_diagnostic).collect(),
        sequence: Some(slice.sequence),
        ..Default::default()
    };
    if let Some(publication) = publication {
        report.publication = buffa::MessageField::some(publication);
    }
    let publication_id = if disposition == Disposition::Ready && !report.outputs.is_empty() {
        Some(
            publication_id
                .ok_or_else(|| {
                    RuntimeError::State(
                        "publishing READY report requires a stable publication identity".into(),
                    )
                })?
                .to_vec(),
        )
    } else {
        None
    };
    Ok(ReportSnapshot {
        request_id: Uuid::now_v7().as_bytes().to_vec(),
        publication_id,
        report,
        terminal: disposition != Disposition::Reconciling,
    })
}

fn validate_complete_outputs(slice: &TargetSlice, outputs: &[Output]) -> Result<(), RuntimeError> {
    let expected = slice.component_hashes().collect::<BTreeSet<_>>();
    let actual = outputs
        .iter()
        .map(|output| output.component_spec_hash)
        .collect::<BTreeSet<_>>();
    if expected != actual || actual.len() != outputs.len() {
        return Err(RuntimeError::State(
            "READY outputs must cover every current component exactly once".into(),
        ));
    }
    for output in outputs {
        if !output.values.is_object() {
            return Err(RuntimeError::State(
                "component output must be a JSON object".into(),
            ));
        }
    }
    Ok(())
}

fn wire_diagnostic(diagnostic: Diagnostic) -> WireDiagnostic {
    let severity = match diagnostic.severity {
        crate::lifecycle::DiagnosticSeverity::Info => WireSeverity::Info,
        crate::lifecycle::DiagnosticSeverity::Warning => WireSeverity::Warning,
        crate::lifecycle::DiagnosticSeverity::Error => WireSeverity::Error,
    };
    let mut value = WireDiagnostic::default()
        .with_code(diagnostic.code)
        .with_message(diagnostic.message)
        .with_severity(severity);
    if let Some(hash) = diagnostic.component_spec_hash {
        value = value.with_component_spec_hash(hash.to_vec());
    }
    if let Some(pointer) = diagnostic.pointer {
        value = value.with_pointer(pointer);
    }
    if let Some(help) = diagnostic.help {
        value = value.with_help(help);
    }
    if let Some(detail) = diagnostic.contract_failure {
        let kind = match detail.kind {
            crate::ContractFailureKind::Compile => WireContractFailureKind::Compile,
            crate::ContractFailureKind::Render => WireContractFailureKind::Render,
            crate::ContractFailureKind::Validate => WireContractFailureKind::Validate,
            crate::ContractFailureKind::Resolve => WireContractFailureKind::Resolve,
        };
        value.contract_failure = buffa::MessageField::some(WireContractFailureDetail {
            consumer: Some(detail.consumer),
            producer: Some(detail.producer),
            pinned_sha: Some(detail.pinned_sha),
            resolved_sha: Some(detail.resolved_sha),
            outputs_schema_at_pinned_json: Some(detail.outputs_schema_at_pinned_json),
            outputs_schema_at_resolved_json: Some(detail.outputs_schema_at_resolved_json),
            consumed_paths: detail.consumed_paths,
            kind: Some(kind.into()),
            excerpt: Some(detail.excerpt),
            source_url: Some(detail.source_url),
            ..Default::default()
        });
    }
    value
}

/// SDK default publication identity over graph, generation, connector, and
/// sorted complete outputs. Native evidence and slice sequence are excluded.
pub fn default_publication_id(slice: &TargetSlice, outputs: &[Output]) -> Option<[u8; 16]> {
    if outputs.is_empty() {
        return None;
    }
    let mut name = Vec::new();
    name.extend_from_slice(b"henosis.dev/connector-publication/v1\0");
    name.extend_from_slice(&slice.graph_id);
    name.extend_from_slice(&slice.generation.to_be_bytes());
    name.extend_from_slice(slice.connector.as_bytes());
    let mut outputs = outputs.iter().collect::<Vec<_>>();
    outputs.sort_by_key(|output| output.component_spec_hash);
    for output in outputs {
        name.extend_from_slice(&output.component_spec_hash);
        let values = serde_json::to_vec(&output.values).ok()?;
        name.extend_from_slice(&(values.len() as u64).to_be_bytes());
        name.extend_from_slice(&values);
    }
    Some(*Uuid::new_v5(&PUBLICATION_NAMESPACE, &name).as_bytes())
}

#[cfg(test)]
mod tests {
    use super::build;
    use crate::Component;
    use crate::ContractFailureDetail;
    use crate::ContractFailureKind;
    use crate::Diagnostic;
    use crate::Disposition;
    use crate::Output;
    use crate::Publication;
    use crate::TargetSlice;

    #[test]
    fn publication_identity_ignores_native_evidence() {
        let slice = non_empty_slice();
        let outputs = vec![Output {
            component_spec_hash: [2; 32],
            values: serde_json::json!({"url":"https://example.test"}),
        }];
        let first = build(
            &slice,
            Disposition::Ready,
            outputs.clone(),
            Vec::new(),
            Some(Publication {
                revision: "one".into(),
                uri: "test://one".into(),
            }),
            Some([9; 16]),
        )
        .unwrap();
        let second = build(
            &slice,
            Disposition::Ready,
            outputs,
            Vec::new(),
            Some(Publication {
                revision: "two".into(),
                uri: "test://two".into(),
            }),
            Some([9; 16]),
        )
        .unwrap();

        assert_eq!(first.publication_id, second.publication_id);
    }

    #[test]
    fn empty_ready_slice_is_non_publishing() {
        let slice = TargetSlice {
            graph_id: [1; 16],
            generation: 1,
            sequence: 4,
            connector: "test".into(),
            components: Vec::new(),
            upstream_outputs: Vec::new(),
            superseded_components: Vec::new(),
        };
        let snapshot = build(
            &slice,
            Disposition::Ready,
            Vec::new(),
            vec![Diagnostic::warning("test.empty", "nothing remains")],
            None,
            None,
        )
        .unwrap();

        assert!(snapshot.publication_id.is_none());
        assert!(snapshot.report.publication.as_option().is_none());
    }

    #[test]
    fn contract_failure_crosses_the_wire_losslessly() {
        let detail = ContractFailureDetail {
            consumer: "consumer".into(),
            producer: "producer".into(),
            pinned_sha: "pinned".into(),
            resolved_sha: "resolved".into(),
            outputs_schema_at_pinned_json: br#"{"type":"object"}"#.to_vec(),
            outputs_schema_at_resolved_json: br#"{"type":"string"}"#.to_vec(),
            consumed_paths: vec!["/url".into()],
            kind: ContractFailureKind::Validate,
            excerpt: "invalid url".into(),
            source_url: "https://example.test/source".into(),
        };
        let snapshot = build(
            &non_empty_slice(),
            Disposition::Failed,
            Vec::new(),
            vec![
                Diagnostic::error("test.contract", "contract failed")
                    .contract_failure(detail.clone()),
            ],
            None,
            None,
        )
        .unwrap();
        let wire = snapshot.report.diagnostics[0]
            .contract_failure
            .as_option()
            .unwrap();

        assert_eq!(wire.consumer.as_deref(), Some(detail.consumer.as_str()));
        assert_eq!(wire.producer.as_deref(), Some(detail.producer.as_str()));
        assert_eq!(wire.pinned_sha.as_deref(), Some(detail.pinned_sha.as_str()));
        assert_eq!(
            wire.resolved_sha.as_deref(),
            Some(detail.resolved_sha.as_str())
        );
        assert_eq!(
            wire.outputs_schema_at_pinned_json.as_deref(),
            Some(detail.outputs_schema_at_pinned_json.as_slice())
        );
        assert_eq!(
            wire.outputs_schema_at_resolved_json.as_deref(),
            Some(detail.outputs_schema_at_resolved_json.as_slice())
        );
        assert_eq!(wire.consumed_paths, detail.consumed_paths);
        assert_eq!(wire.excerpt.as_deref(), Some(detail.excerpt.as_str()));
        assert_eq!(wire.source_url.as_deref(), Some(detail.source_url.as_str()));
    }

    fn non_empty_slice() -> TargetSlice {
        TargetSlice {
            graph_id: [1; 16],
            generation: 1,
            sequence: 4,
            connector: "test".into(),
            components: vec![Component {
                spec_hash: [2; 32],
                name: "component".into(),
                outputs_schema: br#"{"type":"object"}"#.to_vec(),
                connector_context: Vec::new(),
                dependencies: Vec::new(),
            }],
            upstream_outputs: Vec::new(),
            superseded_components: Vec::new(),
        }
    }
}
