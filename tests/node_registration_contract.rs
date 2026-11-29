//! The registration contract a jobworkerp node calls is generated with both
//! sides, so a registry (such as jobworkerp-conductor) can implement it.

use jobworkerp_client::jobworkerp_outbound::registry::v1::{
    NodeHeartbeatRequest, NodeHeartbeatResponse, NodeKind, RegisterNodeRequest,
    RegisterNodeResponse, UnregisterNodeRequest, UnregisterNodeResponse,
    node_registration_service_client::NodeRegistrationServiceClient,
    node_registration_service_server::{NodeRegistrationService, NodeRegistrationServiceServer},
};
use std::time::Duration;
use tonic::{Request, Response, Status};

const NODE: &str = "host-a";
const REGISTRAR: &str = "r1";
const TOKEN: &str = "secret";

struct Registry;

#[tonic::async_trait]
impl NodeRegistrationService for Registry {
    async fn register(
        &self,
        request: Request<RegisterNodeRequest>,
    ) -> Result<Response<RegisterNodeResponse>, Status> {
        let request = request.into_inner();
        if request.join_token != TOKEN {
            return Err(Status::unauthenticated("wrong join token"));
        }
        assert_eq!(request.kind(), NodeKind::Standalone);
        Ok(Response::new(RegisterNodeResponse {
            heartbeat_interval_sec: 30,
        }))
    }

    async fn heartbeat(
        &self,
        request: Request<NodeHeartbeatRequest>,
    ) -> Result<Response<NodeHeartbeatResponse>, Status> {
        Ok(Response::new(NodeHeartbeatResponse {
            registered: request.into_inner().registrar_id == REGISTRAR,
        }))
    }

    async fn unregister(
        &self,
        _request: Request<UnregisterNodeRequest>,
    ) -> Result<Response<UnregisterNodeResponse>, Status> {
        Ok(Response::new(UnregisterNodeResponse {}))
    }
}

#[tokio::test]
async fn a_registry_can_serve_the_contract_a_node_calls() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let (shutdown_tx, shutdown_rx) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        tonic::transport::Server::builder()
            .add_service(NodeRegistrationServiceServer::new(Registry))
            .serve_with_shutdown(address, async {
                let _ = shutdown_rx.await;
            })
            .await
            .unwrap();
    });

    let mut client = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match NodeRegistrationServiceClient::connect(format!("http://{address}")).await {
                Ok(client) => break client,
                Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        }
    })
    .await
    .expect("connect to the test registry");

    let register = |token: &str| RegisterNodeRequest {
        name: NODE.to_string(),
        url: "http://192.168.1.10:9000".to_string(),
        kind: NodeKind::Standalone as i32,
        version: "0.26.0".to_string(),
        description: None,
        registrar_id: REGISTRAR.to_string(),
        join_token: token.to_string(),
    };
    let response = client
        .register(register("secret"))
        .await
        .unwrap()
        .into_inner();
    assert_eq!(response.heartbeat_interval_sec, 30);
    let refused = client.register(register("wrong")).await.unwrap_err();
    assert_eq!(refused.code(), tonic::Code::Unauthenticated);

    let heartbeat = |registrar_id: &str| NodeHeartbeatRequest {
        name: NODE.to_string(),
        registrar_id: registrar_id.to_string(),
        join_token: TOKEN.to_string(),
    };
    assert!(
        client
            .heartbeat(heartbeat("r1"))
            .await
            .unwrap()
            .into_inner()
            .registered
    );
    assert!(
        !client
            .heartbeat(heartbeat("r2"))
            .await
            .unwrap()
            .into_inner()
            .registered
    );
    client
        .unregister(UnregisterNodeRequest {
            name: NODE.to_string(),
            registrar_id: REGISTRAR.to_string(),
            join_token: TOKEN.to_string(),
        })
        .await
        .unwrap();

    shutdown_tx.send(()).unwrap();
    server.await.unwrap();
}
