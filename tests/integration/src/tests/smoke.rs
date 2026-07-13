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
use connector_sdk::Callback;
use connector_sdk::CallbackError;
use connector_sdk::ConcurrencyScope;
use connector_sdk::Connector;
use connector_sdk::ContractError;
use connector_sdk::Diagnostic;
use connector_sdk::MemoryPlanStore;
use connector_sdk::Output;
use connector_sdk::PassContext;
use connector_sdk::PlanOutcome;
use connector_sdk::PlanProposal;
use connector_sdk::Publication;
use connector_sdk::RetireContext;
use connector_sdk::RetireOutcome;
use connector_sdk::ReviewProjection;
use connector_sdk::Runtime;
use connector_sdk::RuntimeConfig;
use connector_sdk::TargetSlice;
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

struct TestConnector {
    pass: AtomicUsize,
    decodes: Arc<AtomicUsize>,
    reject_transition: bool,
    retirement_waits: AtomicUsize,
}

#[async_trait::async_trait]
impl Connector for TestConnector {
    type Desired = Desired;
    type Observation = ();
    type Plan = String;

    fn name(&self) -> &'static str {
        "test"
    }

    fn decode(&self, slice: &TargetSlice) -> Result<Self::Desired, ContractError> {
        self.decodes.fetch_add(1, Ordering::SeqCst);
        Ok(Desired {
            component: slice.components[0].spec_hash,
        })
    }

    fn validate_transition(
        &self,
        _previous_slice: &TargetSlice,
        previous_desired: &Self::Desired,
        _next_slice: &TargetSlice,
        next_desired: &Self::Desired,
    ) -> Result<(), ContractError> {
        if self.reject_transition && previous_desired.component != next_desired.component {
            return Err(ContractError::target("component identity changed"));
        }
        Ok(())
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
        if self.pass.load(Ordering::SeqCst) == 0 {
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
        self.pass.fetch_add(1, Ordering::SeqCst);
        ApplyOutcome::Progress(vec![Diagnostic::info(
            "test.apply.complete",
            "effect reached its postcondition",
        )])
    }

    async fn retire(
        &self,
        _context: RetireContext<'_>,
        _desired: Option<&Self::Desired>,
    ) -> RetireOutcome {
        if self
            .retirement_waits
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |value| value.checked_sub(1))
            .is_ok()
        {
            RetireOutcome::Waiting(connector_sdk::Retry::after(Duration::from_millis(10)))
        } else {
            RetireOutcome::Orphaned
        }
    }
}

#[derive(Default)]
struct FakeCallback {
    reports: Mutex<Vec<ReportSliceRequest>>,
    recovered: Mutex<Option<GraphSlice>>,
}

impl Callback for FakeCallback {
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
        Box::pin(async move {
            Ok(self
                .recovered
                .lock()
                .unwrap()
                .clone()
                .expect("test configured a recovered slice"))
        })
    }
}

#[tokio::test]
async fn runtime_persists_plan_applies_once_and_reports_complete_ready() {
    let root = tempfile::tempdir().unwrap();
    let callback = Arc::new(FakeCallback::default());
    let runtime = Runtime::new(
        RuntimeConfig::new(root.path().into(), MemoryPlanStore::new()),
        TestConnector {
            pass: AtomicUsize::new(0),
            decodes: Arc::new(AtomicUsize::new(0)),
            reject_transition: false,
            retirement_waits: AtomicUsize::new(0),
        },
        callback.clone(),
    )
    .unwrap();
    let request = request(0, "value");
    let bytes = request.encode_to_vec();
    let view = ReconcileSliceRequestView::decode_view(&bytes).unwrap();
    assert_eq!(runtime.accept(&view).await.unwrap(), 0);

    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let ready = callback.reports.lock().unwrap().iter().any(|request| {
                let report = request.report.as_option().unwrap();
                report.dispositions.iter().all(|disposition| {
                    disposition.kind.as_ref().is_some_and(|kind| {
                        kind.to_i32() == ComponentDispositionKind::Ready as i32
                    })
                })
            });
            if ready {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
    let reports = callback.reports.lock().unwrap();
    let ready = reports.last().unwrap();
    assert!(ready.publication_id.is_some());
    assert_eq!(ready.report.outputs.len(), 1);
    assert!(root.path().join("plans").is_dir());
}

#[tokio::test]
async fn conformance_enforces_explicit_plan_stage() {
    connector_sdk_conformance::assert_explicit_plan_stage().await;
}

#[tokio::test]
async fn equal_sequence_conflict_is_rejected_after_atomic_acceptance() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(
        RuntimeConfig::new(root.path().into(), MemoryPlanStore::new()),
        TestConnector {
            pass: AtomicUsize::new(0),
            decodes: Arc::new(AtomicUsize::new(0)),
            reject_transition: false,
            retirement_waits: AtomicUsize::new(0),
        },
        Arc::new(FakeCallback::default()),
    )
    .unwrap();
    let first = request(7, "first");
    let bytes = first.encode_to_vec();
    let view = ReconcileSliceRequestView::decode_view(&bytes).unwrap();
    runtime.accept(&view).await.unwrap();
    let conflict = request(7, "different");
    let bytes = conflict.encode_to_vec();
    let view = ReconcileSliceRequestView::decode_view(&bytes).unwrap();
    assert!(matches!(
        runtime.accept(&view).await,
        Err(connector_sdk::RuntimeError::SequenceConflict(7))
    ));
}

#[tokio::test]
async fn transition_validation_receives_retained_desired_state() {
    let root = tempfile::tempdir().unwrap();
    let runtime = Runtime::new(
        RuntimeConfig::new(root.path().into(), MemoryPlanStore::new()),
        TestConnector {
            pass: AtomicUsize::new(0),
            decodes: Arc::new(AtomicUsize::new(0)),
            reject_transition: true,
            retirement_waits: AtomicUsize::new(0),
        },
        Arc::new(FakeCallback::default()),
    )
    .unwrap();
    let first = request_at(1, 7, "first");
    let bytes = first.encode_to_vec();
    let view = ReconcileSliceRequestView::decode_view(&bytes).unwrap();
    runtime.accept(&view).await.unwrap();
    let next = request_at(2, 8, "different");
    let bytes = next.encode_to_vec();
    let view = ReconcileSliceRequestView::decode_view(&bytes).unwrap();

    assert!(matches!(
        runtime.accept(&view).await,
        Err(connector_sdk::RuntimeError::Invalid(_))
    ));
}

#[tokio::test]
async fn restart_reuses_persisted_decode_output() {
    let root = tempfile::tempdir().unwrap();
    let decodes = Arc::new(AtomicUsize::new(0));
    let callback = Arc::new(FakeCallback::default());
    let request = request(9, "accepted-with-superseded-context");
    *callback.recovered.lock().unwrap() = request.slice.clone().into_option();
    let runtime = Runtime::new(
        RuntimeConfig::new(root.path().into(), MemoryPlanStore::new()),
        TestConnector {
            pass: AtomicUsize::new(0),
            decodes: Arc::clone(&decodes),
            reject_transition: false,
            retirement_waits: AtomicUsize::new(0),
        },
        callback.clone(),
    )
    .unwrap();
    let bytes = request.encode_to_vec();
    let view = ReconcileSliceRequestView::decode_view(&bytes).unwrap();
    runtime.accept(&view).await.unwrap();
    assert_eq!(decodes.load(Ordering::SeqCst), 1);

    let recovered = Runtime::new(
        RuntimeConfig::new(root.path().into(), MemoryPlanStore::new()),
        TestConnector {
            pass: AtomicUsize::new(1),
            decodes: Arc::clone(&decodes),
            reject_transition: false,
            retirement_waits: AtomicUsize::new(0),
        },
        callback,
    )
    .unwrap();
    assert_eq!(recovered.resume().await.unwrap(), 1);
    assert_eq!(decodes.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn conformance_push_ready_and_durable_waiting_retire() {
    let root = tempfile::tempdir().unwrap();
    let callback = Arc::new(FakeCallback::default());
    let runtime = Runtime::new(
        RuntimeConfig::new(root.path().into(), MemoryPlanStore::new()),
        TestConnector {
            pass: AtomicUsize::new(1),
            decodes: Arc::new(AtomicUsize::new(0)),
            reject_transition: false,
            retirement_waits: AtomicUsize::new(1),
        },
        callback.clone(),
    )
    .unwrap();
    let request = request(12, "value");
    let bytes = request.encode_to_vec();
    let view = ReconcileSliceRequestView::decode_view(&bytes).unwrap();
    runtime.accept(&view).await.unwrap();
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if callback.reports.lock().unwrap().iter().any(|request| {
                request.report.as_option().unwrap().dispositions.iter().all(|item| {
                    item.kind.as_ref().is_some_and(|kind| {
                        kind.to_i32() == ComponentDispositionKind::Ready as i32
                    })
                })
            }) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();

    assert!(matches!(
        runtime.retire([1; 16], 1, 13).await,
        Err(connector_sdk::RuntimeError::RetirementPending(_))
    ));
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if runtime.retire([1; 16], 1, 13).await.is_ok() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

fn request(sequence: u64, context: &str) -> ReconcileSliceRequest {
    request_at(1, sequence, context)
}

fn request_at(generation: u64, sequence: u64, context: &str) -> ReconcileSliceRequest {
    let spec = ComponentSpec {
        name: Some("component".into()),
        connector: Some("test".into()),
        connector_context: Some(context.as_bytes().to_vec()),
        ..Default::default()
    };
    let hash = blake3::hash(&spec.encode_to_vec()).as_bytes().to_vec();
    ReconcileSliceRequest {
        slice: MessageField::some(GraphSlice {
            graph_id: Some(vec![1; 16]),
            generation: Some(generation),
            sequence: Some(sequence),
            connector: Some("test".into()),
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
