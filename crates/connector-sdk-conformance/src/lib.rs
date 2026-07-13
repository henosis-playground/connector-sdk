//! Deterministic black-box conformance probes for SDK consumers.

use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::time::Duration;

use buffa::Message as _;
use buffa::MessageField;
use buffa::MessageView as _;
use connector_sdk::ApplyOutcome;
use connector_sdk::Approved;
use connector_sdk::BlockedInput;
use connector_sdk::Callback;
use connector_sdk::CallbackError;
use connector_sdk::ConcurrencyScope;
use connector_sdk::Connector;
use connector_sdk::ContractError;
use connector_sdk::MemoryPlanStore;
use connector_sdk::Output;
use connector_sdk::PassContext;
use connector_sdk::PlanOutcome;
use connector_sdk::PlanProposal;
use connector_sdk::Publication;
use connector_sdk::RetireContext;
use connector_sdk::RetireOutcome;
use connector_sdk::Retry;
use connector_sdk::ReviewProjection;
use connector_sdk::Runtime;
use connector_sdk::RuntimeConfig;
use connector_sdk::TargetSlice;
use connector_sdk::UnknownSlot;
use connector_sdk::henosis_proto::proto::henosis::v1::ComponentDispositionKind;
use connector_sdk::henosis_proto::proto::henosis::v1::ComponentSpec;
use connector_sdk::henosis_proto::proto::henosis::v1::GraphSlice;
use connector_sdk::henosis_proto::proto::henosis::v1::ReconcileSliceRequest;
use connector_sdk::henosis_proto::proto::henosis::v1::ReconcileSliceRequestView;
use connector_sdk::henosis_proto::proto::henosis::v1::RegisteredComponentSpec;
use connector_sdk::henosis_proto::proto::henosis::v1::ReportSliceRequest;
use serde::Deserialize;
use serde::Serialize;

#[derive(Clone, Debug, Serialize, Deserialize)]
struct Desired {
    component: [u8; 32],
}

struct ProbeConnector {
    applied: AtomicUsize,
    retirement_waits: AtomicUsize,
}

#[async_trait::async_trait]
impl Connector for ProbeConnector {
    type Desired = Desired;
    type Observation = ();
    type Plan = String;

    fn name(&self) -> &'static str {
        "sdk-conformance"
    }

    fn decode(&self, slice: &TargetSlice) -> Result<Self::Desired, ContractError> {
        Ok(Desired {
            component: slice.components[0].spec_hash,
        })
    }

    fn concurrency_scope(&self, _desired: &Self::Desired) -> ConcurrencyScope {
        ConcurrencyScope::Connector
    }

    async fn observe(
        &self,
        _context: PassContext<'_>,
        _desired: &Self::Desired,
    ) -> Result<Self::Observation, PlanOutcome<Self::Plan>> {
        Ok(())
    }

    async fn plan(
        &self,
        _context: PassContext<'_>,
        desired: &Self::Desired,
        _observed: &Self::Observation,
    ) -> PlanOutcome<Self::Plan> {
        if self.applied.load(Ordering::SeqCst) == 0 {
            PlanOutcome::Apply(PlanProposal::executable(
                "one-effect".into(),
                ReviewProjection {
                    json: serde_json::json!({"action":"create"}),
                    markdown: "Create target".into(),
                },
            ))
        } else {
            PlanOutcome::Ready {
                proposal: PlanProposal::declarative(ReviewProjection {
                    json: serde_json::json!({"action":"none","status":"ready"}),
                    markdown: "No changes; target is ready.".into(),
                }),
                outputs: vec![Output {
                    component_spec_hash: desired.component,
                    values: serde_json::json!({"url":"https://example.test"}),
                }],
                diagnostics: Vec::new(),
                publication: Some(Publication {
                    revision: "observed:one".into(),
                    uri: "test://target/one".into(),
                }),
            }
        }
    }

    async fn apply(
        &self,
        _context: PassContext<'_>,
        _desired: &Self::Desired,
        plan: &Approved<Self::Plan>,
    ) -> ApplyOutcome {
        assert_eq!(plan.plan(), "one-effect");
        self.applied.fetch_add(1, Ordering::SeqCst);
        ApplyOutcome::Progress(Vec::new())
    }

    async fn retire(
        &self,
        _context: RetireContext<'_>,
        _desired: Option<&Self::Desired>,
    ) -> RetireOutcome {
        if self
            .retirement_waits
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |value| {
                value.checked_sub(1)
            })
            .is_ok()
        {
            RetireOutcome::Waiting(Retry::after(Duration::from_millis(10)))
        } else {
            RetireOutcome::Orphaned
        }
    }
}

#[derive(Default)]
struct ProbeCallback {
    reports: Mutex<Vec<ReportSliceRequest>>,
}

impl Callback for ProbeCallback {
    fn report(
        &self,
        request: ReportSliceRequest,
    ) -> Pin<Box<dyn Future<Output = Result<(), CallbackError>> + Send + '_>> {
        Box::pin(async move {
            self.reports.lock().unwrap().push(request);
            Ok(())
        })
    }

    fn fetch_slice(
        &self,
        _connector: &str,
        _graph_id: [u8; 16],
        _sequence: u64,
    ) -> Pin<Box<dyn Future<Output = Result<GraphSlice, CallbackError>> + Send + '_>> {
        Box::pin(async { panic!("restart fetch is outside this probe") })
    }
}

/// Exercise the public SDK boundary through durable push, plan persistence,
/// READY callback publication, waiting retirement, and the terminal fence.
pub async fn assert_push_ready_retire() {
    let root = tempfile::tempdir().unwrap();
    let callback = Arc::new(ProbeCallback::default());
    let runtime = Runtime::new(
        RuntimeConfig::new(root.path().into(), MemoryPlanStore::new()),
        ProbeConnector {
            applied: AtomicUsize::new(0),
            retirement_waits: AtomicUsize::new(1),
        },
        callback.clone(),
    )
    .unwrap();
    let request = request();
    let bytes = request.encode_to_vec();
    let view = ReconcileSliceRequestView::decode_view(&bytes).unwrap();
    assert_eq!(runtime.accept(&view).await.unwrap(), 1);

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if callback.reports.lock().unwrap().iter().any(|request| {
                let report = request.report.as_option().unwrap();
                report.dispositions.iter().all(|item| {
                    item.kind
                        .as_ref()
                        .is_some_and(|kind| kind.to_i32() == ComponentDispositionKind::Ready as i32)
                }) && request.publication_id.is_some()
                    && report.outputs.len() == 1
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("SDK conformance probe did not reach READY");
    assert!(root.path().join("plans").is_dir());
    assert!(root.path().join("reviews").is_dir());

    assert!(matches!(
        runtime.retire([1; 16], 1, 2).await,
        Err(connector_sdk::RuntimeError::RetirementPending(_))
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if runtime.retire([1; 16], 1, 2).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("SDK conformance probe did not finish retirement");
}

struct ExplicitPlanConnector {
    plan_pass: AtomicUsize,
    mutations: AtomicUsize,
    store: Arc<MemoryPlanStore>,
}

#[async_trait::async_trait]
impl Connector for ExplicitPlanConnector {
    type Desired = Desired;
    type Observation = ();
    type Plan = String;

    fn name(&self) -> &'static str {
        "sdk-conformance"
    }

    fn decode(&self, slice: &TargetSlice) -> Result<Self::Desired, ContractError> {
        Ok(Desired {
            component: slice.components[0].spec_hash,
        })
    }

    fn concurrency_scope(&self, _desired: &Self::Desired) -> ConcurrencyScope {
        ConcurrencyScope::Connector
    }

    async fn observe(
        &self,
        _context: PassContext<'_>,
        _desired: &Self::Desired,
    ) -> Result<Self::Observation, PlanOutcome<Self::Plan>> {
        Ok(())
    }

    async fn plan(
        &self,
        _context: PassContext<'_>,
        desired: &Self::Desired,
        _observed: &Self::Observation,
    ) -> PlanOutcome<Self::Plan> {
        match self.plan_pass.fetch_add(1, Ordering::SeqCst) {
            0 => {
                let mut proposal = PlanProposal::declarative(ReviewProjection {
                    json: serde_json::json!({"status":"blocked"}),
                    markdown: "Blocked on producer output.".into(),
                });
                proposal.blocked_on_inputs.push(BlockedInput {
                    path: "/inputs/url".into(),
                    producer: hex::encode(desired.component),
                    output: "url".into(),
                });
                PlanOutcome::Waiting {
                    proposal,
                    diagnostics: vec![connector_sdk::Diagnostic::info(
                        "test.plan.blocked",
                        "required producer output is unavailable",
                    )],
                    retry: Retry::after(Duration::from_millis(10)),
                }
            }
            1 => {
                let mut proposal = PlanProposal::executable(
                    "mutate-once".into(),
                    ReviewProjection {
                        json: serde_json::json!({"action":"create"}),
                        markdown: "Create target; deployment ID is assigned by provider.".into(),
                    },
                );
                proposal.unknown_slots.push(UnknownSlot {
                    path: "/outputs/deploymentId".into(),
                    reason: "provider-assigned during apply".into(),
                });
                PlanOutcome::Apply(proposal)
            }
            _ => PlanOutcome::Ready {
                proposal: PlanProposal::declarative(ReviewProjection {
                    json: serde_json::json!({"status":"ready"}),
                    markdown: "No changes.".into(),
                }),
                outputs: vec![Output {
                    component_spec_hash: desired.component,
                    values: serde_json::json!({"deploymentId":"deployment-1"}),
                }],
                diagnostics: Vec::new(),
                publication: Some(Publication {
                    revision: "deployment-1".into(),
                    uri: "test://deployment-1".into(),
                }),
            },
        }
    }

    async fn apply(
        &self,
        context: PassContext<'_>,
        _desired: &Self::Desired,
        plan: &Approved<Self::Plan>,
    ) -> ApplyOutcome {
        assert_eq!(plan.plan(), "mutate-once");
        let records = self.store.records(context.graph_id).await;
        assert_eq!(records.len(), 2, "S2 append must precede mutation");
        let blocked: serde_json::Value = serde_json::from_slice(&records[0]).unwrap();
        let apply: serde_json::Value = serde_json::from_slice(&records[1]).unwrap();
        assert_eq!(blocked["status"], "blocked");
        assert_eq!(blocked["blockedOnInputs"][0]["output"], "url");
        assert_eq!(apply["status"], "apply");
        assert_eq!(apply["unknownSlots"][0]["path"], "/outputs/deploymentId");
        self.mutations.fetch_add(1, Ordering::SeqCst);
        ApplyOutcome::Progress(Vec::new())
    }

    async fn retire(
        &self,
        _context: RetireContext<'_>,
        _desired: Option<&Self::Desired>,
    ) -> RetireOutcome {
        RetireOutcome::Orphaned
    }
}

/// Prove that blocked and apply plans are appended in graph order, that honest
/// unknown/input declarations survive the envelope, and that mutation cannot
/// run before the authoritative append.
pub async fn assert_explicit_plan_stage() {
    let root = tempfile::tempdir().unwrap();
    let store = MemoryPlanStore::new();
    let callback = Arc::new(ProbeCallback::default());
    let runtime = Runtime::new(
        RuntimeConfig::new(root.path().into(), store.clone()),
        ExplicitPlanConnector {
            plan_pass: AtomicUsize::new(0),
            mutations: AtomicUsize::new(0),
            store: store.clone(),
        },
        callback.clone(),
    )
    .unwrap();
    let request = request();
    let bytes = request.encode_to_vec();
    let view = ReconcileSliceRequestView::decode_view(&bytes).unwrap();
    runtime.accept(&view).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if store.records([1; 16]).await.len() >= 3 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("explicit plan conformance probe did not reach READY");
    let records = store.records([1; 16]).await;
    assert_eq!(records.len(), 3);
    let statuses = records
        .iter()
        .map(|record| {
            serde_json::from_slice::<serde_json::Value>(record).unwrap()["status"].clone()
        })
        .collect::<Vec<_>>();
    assert_eq!(
        statuses,
        vec![
            serde_json::json!("blocked"),
            serde_json::json!("apply"),
            serde_json::json!("ready"),
        ]
    );
}

fn request() -> ReconcileSliceRequest {
    let spec = ComponentSpec {
        name: Some("component".into()),
        connector: Some("sdk-conformance".into()),
        connector_context: Some(b"value".to_vec()),
        ..Default::default()
    };
    let hash = blake3::hash(&spec.encode_to_vec()).as_bytes().to_vec();
    ReconcileSliceRequest {
        slice: MessageField::some(GraphSlice {
            graph_id: Some(vec![1; 16]),
            generation: Some(1),
            sequence: Some(1),
            connector: Some("sdk-conformance".into()),
            components: vec![RegisteredComponentSpec {
                hash: Some(hash),
                spec: MessageField::some(spec),
                ..Default::default()
            }],
            ..Default::default()
        }),
        ..Default::default()
    }
}
