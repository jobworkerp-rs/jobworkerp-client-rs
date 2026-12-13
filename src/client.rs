#![allow(clippy::missing_errors_doc)]

pub mod auth;
pub mod function_set_yaml;
pub mod helper;
pub mod manifest_yaml;
pub mod plugin;
#[cfg(test)]
pub(crate) mod test_support;
pub mod worker_yaml;
pub mod wrapper;
pub mod yaml_common;

use crate::grpc::GrpcConnection;
use crate::jobworkerp::function::service::{
    function_service_client::FunctionServiceClient,
    function_set_service_client::FunctionSetServiceClient,
};
use crate::jobworkerp::service::{
    job_processing_status_service_client::JobProcessingStatusServiceClient,
    job_restore_service_client::JobRestoreServiceClient,
    job_result_service_client::JobResultServiceClient, job_service_client::JobServiceClient,
    plugin_service_client::PluginServiceClient, runner_service_client::RunnerServiceClient,
    worker_instance_service_client::WorkerInstanceServiceClient,
    worker_service_client::WorkerServiceClient,
};
use anyhow::Result;
pub use auth::{AUTH_METADATA_KEY, AuthInterceptor, JobworkerpChannel};
use std::time::Duration;

// RunnerData includes self-contained protobuf schemas for every exposed method.
// Keep this bounded while accommodating multi-method plugin runners.
const RUNNER_MAX_DECODING_MESSAGE_SIZE: usize = 16 * 1024 * 1024 - 1;

/// The server receives messages up to tonic's default 4 MiB; refusing larger
/// ones here gives a clear local error instead of a transport failure.
pub const PLUGIN_SERVICE_MAX_ENCODING_MESSAGE_SIZE: usize = 4 * 1024 * 1024;

#[derive(Debug, Clone)]
pub struct JobworkerpClient {
    pub address: String,
    pub request_timeout: Option<Duration>,
    connection: GrpcConnection,
    auth: AuthInterceptor,
}

impl JobworkerpClient {
    pub async fn new(addr: String, request_timeout: Option<Duration>) -> Result<Self> {
        let use_tls = addr.starts_with("https://");
        let con = GrpcConnection::new(addr.clone(), request_timeout, use_tls).await?;
        Ok(Self {
            address: addr,
            request_timeout,
            connection: con,
            auth: AuthInterceptor::default(),
        })
    }
    /// Send `token` as the `jobworkerp-auth` metadata of every request, for a
    /// server that sets `AUTH_TOKEN`. An empty token is sent as an empty header.
    pub fn with_auth_token(mut self, token: &str) -> Result<Self> {
        self.auth = AuthInterceptor::with_token(token)?;
        Ok(self)
    }
    pub async fn init_grpc_connection(&self) -> Result<()> {
        self.connection.reconnect().await
    }
    async fn channel(&self) -> JobworkerpChannel {
        let cell = self.connection.read_channel().await;
        JobworkerpChannel::new(cell.clone(), self.auth.clone())
    }
    pub async fn runner_client(&self) -> RunnerServiceClient<JobworkerpChannel> {
        RunnerServiceClient::new(self.channel().await)
            .max_decoding_message_size(RUNNER_MAX_DECODING_MESSAGE_SIZE)
    }
    pub async fn worker_client(&self) -> WorkerServiceClient<JobworkerpChannel> {
        WorkerServiceClient::new(self.channel().await).max_decoding_message_size(128 * 1024 * 1024)
    }
    pub async fn function_client(&self) -> FunctionServiceClient<JobworkerpChannel> {
        FunctionServiceClient::new(self.channel().await)
    }
    pub async fn function_set_client(&self) -> FunctionSetServiceClient<JobworkerpChannel> {
        FunctionSetServiceClient::new(self.channel().await)
    }
    pub async fn job_client(&self) -> JobServiceClient<JobworkerpChannel> {
        JobServiceClient::new(self.channel().await)
            .max_decoding_message_size(128 * 1024 * 1024) // 128MB for large responses
            .max_encoding_message_size(64 * 1024 * 1024) // 64MB for large requests
    }
    pub async fn job_processing_status_client(
        &self,
    ) -> JobProcessingStatusServiceClient<JobworkerpChannel> {
        JobProcessingStatusServiceClient::new(self.channel().await)
            .max_decoding_message_size(128 * 1024 * 1024)
    }
    pub async fn job_restore_client(&self) -> JobRestoreServiceClient<JobworkerpChannel> {
        JobRestoreServiceClient::new(self.channel().await)
            .max_decoding_message_size(128 * 1024 * 1024)
    }
    pub async fn job_result_client(&self) -> JobResultServiceClient<JobworkerpChannel> {
        JobResultServiceClient::new(self.channel().await)
            .max_decoding_message_size(128 * 1024 * 1024)
    }
    pub async fn worker_instance_client(&self) -> WorkerInstanceServiceClient<JobworkerpChannel> {
        WorkerInstanceServiceClient::new(self.channel().await)
    }
    pub async fn plugin_client(&self) -> PluginServiceClient<JobworkerpChannel> {
        PluginServiceClient::new(self.channel().await)
            .max_encoding_message_size(PLUGIN_SERVICE_MAX_ENCODING_MESSAGE_SIZE)
    }
}

pub trait UseJobworkerpClient {
    fn jobworkerp_client(&self) -> &JobworkerpClient;
}

#[cfg(test)]
mod tests {
    use super::{AUTH_METADATA_KEY, test_support::TestServer};
    use crate::jobworkerp::{
        data::{Runner, RunnerData, RunnerType},
        service::{
            CountCondition, CountResponse, CreateRunnerRequest, CreateRunnerResponse,
            FindListRequest, FindRunnerListRequest, OptionalRunnerResponse, RunnerNameRequest,
            SuccessResponse,
            runner_service_server::{RunnerService, RunnerServiceServer},
        },
    };
    use futures::Stream;
    use std::{pin::Pin, sync::Arc};
    use tonic::{Request, Response, Status};

    #[derive(Debug)]
    struct LargeRunnerService {
        runner: Runner,
        auth_headers: std::sync::Mutex<Vec<Option<String>>>,
    }

    #[tonic::async_trait]
    impl RunnerService for LargeRunnerService {
        type FindListStream = Pin<Box<dyn Stream<Item = Result<Runner, Status>> + Send>>;
        type FindListByStream = Pin<Box<dyn Stream<Item = Result<Runner, Status>> + Send>>;

        async fn create(
            &self,
            _request: Request<CreateRunnerRequest>,
        ) -> Result<Response<CreateRunnerResponse>, Status> {
            Err(Status::unimplemented("not used by this test"))
        }

        async fn delete(
            &self,
            _request: Request<crate::jobworkerp::data::RunnerId>,
        ) -> Result<Response<SuccessResponse>, Status> {
            Err(Status::unimplemented("not used by this test"))
        }

        async fn find(
            &self,
            _request: Request<crate::jobworkerp::data::RunnerId>,
        ) -> Result<Response<OptionalRunnerResponse>, Status> {
            Err(Status::unimplemented("not used by this test"))
        }

        async fn find_by_name(
            &self,
            request: Request<RunnerNameRequest>,
        ) -> Result<Response<OptionalRunnerResponse>, Status> {
            let auth = request
                .metadata()
                .get(AUTH_METADATA_KEY)
                .and_then(|v| v.to_str().ok())
                .map(str::to_string);
            self.auth_headers.lock().unwrap().push(auth);
            Ok(Response::new(OptionalRunnerResponse {
                data: Some(self.runner.clone()),
            }))
        }

        async fn find_list(
            &self,
            _request: Request<FindListRequest>,
        ) -> Result<Response<Self::FindListStream>, Status> {
            Err(Status::unimplemented("not used by this test"))
        }

        async fn count(
            &self,
            _request: Request<CountCondition>,
        ) -> Result<Response<CountResponse>, Status> {
            Err(Status::unimplemented("not used by this test"))
        }

        async fn find_list_by(
            &self,
            _request: Request<FindRunnerListRequest>,
        ) -> Result<Response<Self::FindListByStream>, Status> {
            Err(Status::unimplemented("not used by this test"))
        }

        async fn count_by(
            &self,
            _request: Request<crate::jobworkerp::service::CountRunnerRequest>,
        ) -> Result<Response<CountResponse>, Status> {
            Err(Status::unimplemented("not used by this test"))
        }
    }

    #[tokio::test]
    async fn runner_client_decodes_a_runner_response_larger_than_tonics_default_limit() {
        let runner = Runner {
            id: None,
            data: Some(RunnerData {
                name: "large-schema-runner".to_string(),
                description: "x".repeat(5 * 1024 * 1024),
                runner_type: RunnerType::Plugin as i32,
                runner_settings_proto: String::new(),
                definition: String::new(),
                method_proto_map: None,
            }),
        };
        let service = Arc::new(LargeRunnerService {
            runner,
            auth_headers: std::sync::Mutex::default(),
        });
        let server = TestServer::start(tonic::service::Routes::new(RunnerServiceServer::from_arc(
            service,
        )))
        .await;
        let response = server
            .client
            .runner_client()
            .await
            .find_by_name(RunnerNameRequest {
                name: "large-schema-runner".to_string(),
            })
            .await
            .expect("decode a response larger than the default 4 MiB limit")
            .into_inner();

        assert_eq!(
            response
                .data
                .expect("runner response")
                .data
                .expect("runner data")
                .name,
            "large-schema-runner"
        );

        server.stop().await;
    }

    #[tokio::test]
    async fn every_service_client_sends_the_connection_auth_token() {
        let service = Arc::new(LargeRunnerService {
            runner: Runner::default(),
            auth_headers: std::sync::Mutex::default(),
        });
        let server = TestServer::start(tonic::service::Routes::new(RunnerServiceServer::from_arc(
            service.clone(),
        )))
        .await;
        let request = || RunnerNameRequest {
            name: "any".to_string(),
        };

        server
            .client
            .runner_client()
            .await
            .find_by_name(request())
            .await
            .expect("without a token");
        let client = server
            .client
            .clone()
            .with_auth_token("tok")
            .expect("valid token");
        client
            .runner_client()
            .await
            .find_by_name(request())
            .await
            .expect("with a token");

        assert_eq!(
            *service.auth_headers.lock().unwrap(),
            vec![None, Some("tok".to_string())]
        );
        server.stop().await;
    }
}
