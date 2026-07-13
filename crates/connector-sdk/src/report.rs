//! Complete report construction, validation, and stable identities.

use std::collections::BTreeSet;

use henosis_proto::proto::henosis::v1::ComponentDisposition;
use henosis_proto::proto::henosis::v1::ComponentDispositionKind;
use henosis_proto::proto::henosis::v1::ComponentOutputs;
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
) -> Result<ReportSnapshot, RuntimeError> {
    if disposition != Disposition::Ready && !outputs.is_empty() {
        return Err(RuntimeError::State(
            "only READY reports may contain outputs".into(),
        ));
    }
    if disposition == Disposition::Ready {
        validate_complete_outputs(slice, &outputs)?;
        if publication.is_none() {
            return Err(RuntimeError::State(
                "READY report requires publication evidence".into(),
            ));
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
        Some(stable_publication_id(&report))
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
    value
}

fn stable_publication_id(report: &SliceReport) -> Vec<u8> {
    let mut name = Vec::new();
    name.extend_from_slice(b"henosis.dev/connector-publication/v1\0");
    name.extend_from_slice(report.graph_id.as_deref().unwrap_or_default());
    name.extend_from_slice(&report.generation.unwrap_or_default().to_be_bytes());
    name.extend_from_slice(report.connector.as_deref().unwrap_or_default().as_bytes());
    for output in &report.outputs {
        name.extend_from_slice(output.component_spec_hash.as_deref().unwrap_or_default());
        let values = output.values_json.as_deref().unwrap_or_default();
        name.extend_from_slice(&(values.len() as u64).to_be_bytes());
        name.extend_from_slice(values);
    }
    if let Some(publication) = report.publication.as_option() {
        name.extend_from_slice(
            publication
                .revision
                .as_deref()
                .unwrap_or_default()
                .as_bytes(),
        );
        name.extend_from_slice(publication.uri.as_deref().unwrap_or_default().as_bytes());
    }
    Uuid::new_v5(&PUBLICATION_NAMESPACE, &name)
        .as_bytes()
        .to_vec()
}
