//! In-process gRPC servers for tests that exercise `JobworkerpClient`.

use super::JobworkerpClient;
use tokio::{sync::oneshot, task::JoinHandle, time};

pub struct TestServer {
    pub client: JobworkerpClient,
    pub endpoint: String,
    shutdown: oneshot::Sender<()>,
    handle: JoinHandle<()>,
}

impl TestServer {
    /// Serve `routes` on a free local port and connect a client to it.
    pub async fn start(routes: tonic::service::Routes) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind test listener");
        let address = listener.local_addr().expect("get test listener address");
        drop(listener);

        let (shutdown_tx, shutdown_rx) = oneshot::channel();
        let handle = tokio::spawn(async move {
            tonic::transport::Server::builder()
                .add_routes(routes)
                .serve_with_shutdown(address, async {
                    let _ = shutdown_rx.await;
                })
                .await
                .expect("serve test service");
        });

        let endpoint = format!("http://{address}");
        let client = time::timeout(time::Duration::from_secs(2), async {
            loop {
                match JobworkerpClient::new(endpoint.clone(), None).await {
                    Ok(client) => break client,
                    Err(_) => time::sleep(time::Duration::from_millis(10)).await,
                }
            }
        })
        .await
        .expect("connect to test service");

        Self {
            client,
            endpoint,
            shutdown: shutdown_tx,
            handle,
        }
    }

    pub async fn stop(self) {
        let _ = self.shutdown.send(());
        self.handle.await.expect("join test service");
    }
}
