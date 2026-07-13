//! Generated push-contract serving and process lifecycle.

use std::sync::Arc;

use axum::http::StatusCode;
use axum::routing::get;
use connectrpc::ConnectError;
use connectrpc::ErrorCode;
use connectrpc::RequestContext;
use connectrpc::Router;
use connectrpc::ServiceRequest;
use connectrpc::ServiceResult;
use henosis_proto::connect::henosis::v1::ConnectorService;
use henosis_proto::proto::henosis::v1::ReconcileSliceRequest;
use henosis_proto::proto::henosis::v1::ReconcileSliceResponse;
use henosis_proto::proto::henosis::v1::RetireSliceRequest;
use henosis_proto::proto::henosis::v1::RetireSliceResponse;
use http::Uri;
use tracing_subscriber::EnvFilter;
use tracing_subscriber::fmt::format::FmtSpan;

use crate::Connector;
use crate::CoreCallback;
use crate::Runtime;
use crate::RuntimeConfig;
use crate::RuntimeError;

/// Common process configuration; target configuration remains connector-owned.
#[derive(Clone, Debug)]
pub struct ServeConfig {
    /// Listener address, for example `0.0.0.0:8082`.
    pub bind: String,
    /// Core `ConnectRPC` origin.
    pub core_uri: Uri,
    /// Optional callback bearer token.
    pub core_token: Option<String>,
    /// Durable runtime configuration.
    pub runtime: RuntimeConfig,
    /// Default tracing filter when `RUST_LOG` is absent.
    pub telemetry_filter: String,
}

/// Initialize telemetry, recover retained levels, and serve push/retire plus
/// readiness until graceful shutdown.
pub async fn serve<C>(config: ServeConfig, connector: C) -> anyhow::Result<()>
where
    C: Connector,
{
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| EnvFilter::new(&config.telemetry_filter)),
        )
        .with_span_events(FmtSpan::CLOSE)
        .try_init()
        .map_err(|error| anyhow::anyhow!(error.to_string()))?;
    let callback = Arc::new(CoreCallback::new(config.core_uri, config.core_token));
    let runtime = Runtime::new(config.runtime, connector, callback)?;
    runtime.resume().await?;
    let connect = Router::new().add_service(Arc::new(Handler { runtime }));
    let router = axum::Router::new()
        .route("/healthz", get(|| async { StatusCode::OK }))
        .fallback_service(connect.into_axum_service());
    let listener = tokio::net::TcpListener::bind(config.bind).await?;
    axum::serve(listener, router)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
        })
        .await?;
    Ok(())
}

struct Handler<C>
where
    C: Connector,
{
    runtime: Arc<Runtime<C>>,
}

impl<C> ConnectorService for Handler<C>
where
    C: Connector,
{
    async fn reconcile_slice<'a>(
        &'a self,
        _context: RequestContext,
        request: ServiceRequest<'_, ReconcileSliceRequest>,
    ) -> ServiceResult<impl connectrpc::Encodable<ReconcileSliceResponse> + Send + use<'a, C>> {
        let sequence = self.runtime.accept(&request).await.map_err(connect_error)?;
        Ok(ReconcileSliceResponse::default()
            .with_accepted_sequence(sequence)
            .into())
    }

    async fn retire_slice<'a>(
        &'a self,
        _context: RequestContext,
        request: ServiceRequest<'_, RetireSliceRequest>,
    ) -> ServiceResult<impl connectrpc::Encodable<RetireSliceResponse> + Send + use<'a, C>> {
        let slice = request
            .slice
            .as_option()
            .ok_or_else(|| ConnectError::invalid_argument("slice is required"))?;
        if slice.connector != Some(self.runtime.connector_name()) {
            return Err(ConnectError::invalid_argument(format!(
                "slice.connector must be {:?}",
                self.runtime.connector_name()
            )));
        }
        let graph_id = slice
            .graph_id
            .and_then(|bytes| bytes.try_into().ok())
            .ok_or_else(|| {
                ConnectError::invalid_argument("slice.graph_id must contain exactly 16 bytes")
            })?;
        let generation = slice
            .generation
            .filter(|generation| *generation > 0)
            .ok_or_else(|| {
                ConnectError::invalid_argument("slice.generation must be greater than zero")
            })?;
        let sequence = slice
            .sequence
            .ok_or_else(|| ConnectError::invalid_argument("slice.sequence is required"))?;
        let retired = self
            .runtime
            .retire(graph_id, generation, sequence)
            .await
            .map_err(connect_error)?;
        Ok(RetireSliceResponse::default()
            .with_retired_generation(retired)
            .into())
    }
}

fn connect_error(error: RuntimeError) -> ConnectError {
    let code = match error {
        RuntimeError::Invalid(_) => ErrorCode::InvalidArgument,
        RuntimeError::Retired | RuntimeError::SequenceConflict(_) | RuntimeError::Retirement(_) => {
            ErrorCode::FailedPrecondition
        }
        RuntimeError::Callback(_) | RuntimeError::RetirementPending(_) => ErrorCode::Unavailable,
        RuntimeError::State(_) => ErrorCode::Internal,
    };
    ConnectError::new(code, error.to_string())
}
