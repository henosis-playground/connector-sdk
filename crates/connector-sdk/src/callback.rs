//! Core callback transport hidden behind one SDK boundary.

use std::future::Future;
use std::pin::Pin;

use connectrpc::client::ClientConfig;
use connectrpc::client::HttpClient;
use henosis_proto::connect::henosis::v1::ConnectorCallbackServiceClient;
use henosis_proto::proto::henosis::v1::FetchSliceRequest;
use henosis_proto::proto::henosis::v1::GraphSlice;
use henosis_proto::proto::henosis::v1::ReportSliceRequest;
use http::Uri;
use thiserror::Error;

/// Replaceable core callback boundary used by conformance tests.
pub trait Callback: Send + Sync + 'static {
    /// Deliver one durable, complete report snapshot.
    fn report(
        &self,
        request: ReportSliceRequest,
    ) -> Pin<Box<dyn Future<Output = Result<(), CallbackError>> + Send + '_>>;

    /// Recover one exact accepted slice after restart.
    fn fetch_slice(
        &self,
        connector: &str,
        graph_id: [u8; 16],
        sequence: u64,
    ) -> Pin<Box<dyn Future<Output = Result<GraphSlice, CallbackError>> + Send + '_>>;
}

/// Transient core callback failure.
#[derive(Debug, Error)]
#[error("core callback failed: {0}")]
pub struct CallbackError(String);

/// Generated `ConnectRPC` callback client.
#[derive(Clone)]
pub struct CoreCallback {
    client: ConnectorCallbackServiceClient<HttpClient>,
}

impl CoreCallback {
    /// Construct a plaintext callback client with optional bearer auth.
    pub fn new(uri: Uri, token: Option<String>) -> Self {
        let mut config = ClientConfig::new(uri);
        if let Some(token) = token {
            config = config.with_default_header("authorization", format!("Bearer {token}"));
        }
        Self {
            client: ConnectorCallbackServiceClient::new(HttpClient::plaintext(), config),
        }
    }
}

impl Callback for CoreCallback {
    fn report(
        &self,
        request: ReportSliceRequest,
    ) -> Pin<Box<dyn Future<Output = Result<(), CallbackError>> + Send + '_>> {
        Box::pin(async move {
            self.client
                .report_slice(request)
                .await
                .map(|_| ())
                .map_err(|error| CallbackError(error.to_string()))
        })
    }

    fn fetch_slice(
        &self,
        connector: &str,
        graph_id: [u8; 16],
        sequence: u64,
    ) -> Pin<Box<dyn Future<Output = Result<GraphSlice, CallbackError>> + Send + '_>> {
        let connector = connector.to_owned();
        Box::pin(async move {
            self.client
                .fetch_slice(FetchSliceRequest {
                    graph_id: Some(graph_id.to_vec()),
                    connector: Some(connector),
                    sequence: Some(sequence),
                    ..Default::default()
                })
                .await
                .map_err(|error| CallbackError(error.to_string()))?
                .into_owned()
                .slice
                .into_option()
                .ok_or_else(|| CallbackError("core omitted recovered slice".into()))
        })
    }
}
