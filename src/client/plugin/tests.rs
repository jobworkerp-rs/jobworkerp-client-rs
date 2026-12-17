use super::*;
use crate::client::{AUTH_METADATA_KEY, JobworkerpClient, test_support::TestServer};
use crate::jobworkerp::{
    data::{
        InstalledPluginState, PluginAbiVersion, PluginArtifact, PluginInstallUnavailableReason,
        RunnerId,
    },
    service::{
        FindInstalledPluginListRequest, GetPluginInstallCapabilitiesRequest, InstallPluginRequest,
        UninstallPluginRequest, install_plugin_request,
        plugin_service_server::{PluginService, PluginServiceServer},
    },
};
use futures::Stream;
use std::{
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};
use tonic::{Request, Response, Status, Streaming, metadata::MetadataMap};
use tonic_types::{ErrorDetails, StatusExt};

const MIB: usize = PLUGIN_INSTALL_CHUNK_SIZE;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InstallBehavior {
    Accept,
    RejectNameTaken,
    Hang,
}

#[derive(Debug, Default)]
struct Seen {
    capabilities_metadata: Vec<MetadataMap>,
    install_metadata: Vec<MetadataMap>,
    install_messages: Vec<InstallPluginRequest>,
}

#[derive(Debug, Clone)]
struct MockPluginService {
    install: InstallBehavior,
    list_items: Vec<InstalledPlugin>,
    list_fails_after_items: bool,
    seen: Arc<Mutex<Seen>>,
}

impl MockPluginService {
    fn new(install: InstallBehavior) -> Self {
        Self {
            install,
            list_items: vec![],
            list_fails_after_items: false,
            seen: Arc::default(),
        }
    }

    fn rejection(code: tonic::Code, reason: &str) -> Status {
        Status::with_error_details(
            code,
            format!("rejected: {reason}"),
            ErrorDetails::with_error_info(reason, PLUGIN_INSTALL_ERROR_DOMAIN, HashMap::new()),
        )
    }
}

#[tonic::async_trait]
impl PluginService for MockPluginService {
    type FindInstalledListStream =
        Pin<Box<dyn Stream<Item = Result<InstalledPlugin, Status>> + Send>>;

    async fn get_capabilities(
        &self,
        request: Request<GetPluginInstallCapabilitiesRequest>,
    ) -> Result<Response<PluginInstallCapabilities>, Status> {
        self.seen
            .lock()
            .unwrap()
            .capabilities_metadata
            .push(request.metadata().clone());
        Ok(Response::new(sample_capabilities()))
    }

    async fn install(
        &self,
        request: Request<Streaming<InstallPluginRequest>>,
    ) -> Result<Response<InstallPluginResponse>, Status> {
        self.seen
            .lock()
            .unwrap()
            .install_metadata
            .push(request.metadata().clone());
        if self.install == InstallBehavior::Hang {
            tokio::time::sleep(Duration::from_secs(5)).await;
            return Err(Status::internal("hung"));
        }
        let mut stream = request.into_inner();
        let mut header = None;
        while let Some(message) = stream.message().await? {
            if let Some(install_plugin_request::Request::Header(h)) = &message.request {
                header = Some(h.clone());
            }
            self.seen.lock().unwrap().install_messages.push(message);
        }
        if self.install == InstallBehavior::RejectNameTaken {
            return Err(Self::rejection(
                tonic::Code::FailedPrecondition,
                "RUNNER_NAME_TAKEN",
            ));
        }
        let header = header.ok_or_else(|| Status::invalid_argument("no header"))?;
        Ok(Response::new(InstallPluginResponse {
            installed: Some(InstalledPlugin {
                plugin_id: header.plugin_id,
                runner_id: Some(RunnerId { value: 9 }),
                runner_name: header.runner_name,
                state: InstalledPluginState::Loaded as i32,
                artifact: header.artifact.map(|a| PluginArtifact {
                    installed_at: 1,
                    ..a
                }),
                loaded_path: None,
            }),
            previous: None,
            updated: false,
        }))
    }

    async fn uninstall(
        &self,
        request: Request<UninstallPluginRequest>,
    ) -> Result<Response<UninstallPluginResponse>, Status> {
        let request = request.into_inner();
        if request.plugin_id == "installed" {
            Ok(Response::new(UninstallPluginResponse {
                removed_runner_id: Some(RunnerId {
                    value: if request.force { 2 } else { 1 },
                }),
            }))
        } else {
            Err(Self::rejection(tonic::Code::NotFound, "PLUGIN_NOT_FOUND"))
        }
    }

    async fn find_installed_list(
        &self,
        _request: Request<FindInstalledPluginListRequest>,
    ) -> Result<Response<Self::FindInstalledListStream>, Status> {
        let mut items: Vec<Result<InstalledPlugin, Status>> =
            self.list_items.iter().cloned().map(Ok).collect();
        if self.list_fails_after_items {
            items.push(Err(Status::internal("broken list")));
        }
        Ok(Response::new(Box::pin(futures::stream::iter(items))))
    }
}

fn sample_capabilities() -> PluginInstallCapabilities {
    PluginInstallCapabilities {
        enabled: true,
        unavailable_reason: None,
        target: "x86_64-unknown-linux-gnu".to_string(),
        abi: Some(PluginAbiVersion { major: 2, minor: 1 }),
        max_file_bytes: 1024,
        free_bytes: Some(4096),
        x86_64_level: Some(3),
        cuda_libraries: None,
    }
}

fn sample_installed(plugin_id: &str) -> InstalledPlugin {
    InstalledPlugin {
        plugin_id: plugin_id.to_string(),
        runner_id: None,
        runner_name: String::new(),
        state: InstalledPluginState::FilesOnly as i32,
        artifact: None,
        loaded_path: None,
    }
}

fn spec() -> PluginInstallSpec {
    PluginInstallSpec {
        plugin_id: "hello".to_string(),
        runner_name: "Hello".to_string(),
        description: "hello plugin".to_string(),
        version: "1.0.0".to_string(),
        variant: "cpu".to_string(),
        file_name: "libplugin_runner_hello.so".to_string(),
    }
}

fn patterned_bytes(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

async fn start(service: MockPluginService) -> TestServer {
    TestServer::start(tonic::service::Routes::new(PluginServiceServer::new(
        service,
    )))
    .await
}

fn request_metadata() -> HashMap<String, String> {
    HashMap::from([("user_id".to_string(), "tester".to_string())])
}

fn chunk_sizes(messages: &[InstallPluginRequest]) -> Vec<usize> {
    messages
        .iter()
        .filter_map(|m| match &m.request {
            Some(install_plugin_request::Request::Chunk(c)) => Some(c.len()),
            _ => None,
        })
        .collect()
}

fn joined_chunks(messages: &[InstallPluginRequest]) -> Vec<u8> {
    messages
        .iter()
        .filter_map(|m| match &m.request {
            Some(install_plugin_request::Request::Chunk(c)) => Some(c.as_slice()),
            _ => None,
        })
        .flatten()
        .copied()
        .collect()
}

#[test]
fn digest_of_bytes_matches_known_vectors() {
    assert_eq!(
        ArtifactDigest::of_bytes(b"abc"),
        ArtifactDigest {
            size: 3,
            sha256: "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad".to_string(),
        }
    );
    assert_eq!(
        ArtifactDigest::of_bytes(b""),
        ArtifactDigest {
            size: 0,
            sha256: "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855".to_string(),
        }
    );
}

#[tokio::test]
async fn digest_of_file_matches_digest_of_bytes() {
    let bytes = patterned_bytes(MIB * 2 + 17);
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), &bytes).unwrap();
    assert_eq!(
        ArtifactDigest::of_file(file.path()).await.unwrap(),
        ArtifactDigest::of_bytes(&bytes)
    );
}

#[tokio::test]
async fn digest_of_missing_file_is_an_io_error() {
    let dir = tempfile::tempdir().unwrap();
    assert!(
        ArtifactDigest::of_file(&dir.path().join("missing.so"))
            .await
            .is_err()
    );
}

#[test]
fn default_install_timeout_adds_a_second_per_started_mib() {
    let mib = MIB as u64;
    assert_eq!(default_install_timeout(0), Duration::from_secs(60));
    assert_eq!(default_install_timeout(1), Duration::from_secs(61));
    assert_eq!(default_install_timeout(mib), Duration::from_secs(61));
    assert_eq!(default_install_timeout(mib + 1), Duration::from_secs(62));
}

#[tokio::test]
async fn install_bytes_sends_the_header_first_then_the_file_in_chunks() {
    let service = MockPluginService::new(InstallBehavior::Accept);
    let seen = service.seen.clone();
    let server = start(service).await;
    let bytes = patterned_bytes(MIB * 2 + MIB / 2);

    let response = install_bytes(
        &server.client,
        &request_metadata(),
        &spec(),
        bytes.clone(),
        None,
    )
    .await
    .expect("install");

    let installed = response.installed.expect("installed");
    assert_eq!(installed.plugin_id, "hello");
    assert_eq!(installed.runner_id, Some(RunnerId { value: 9 }));
    {
        let seen = seen.lock().unwrap();
        let Some(install_plugin_request::Request::Header(header)) =
            &seen.install_messages[0].request
        else {
            panic!("first message is not the header");
        };
        let spec = spec();
        assert_eq!(header.plugin_id, spec.plugin_id);
        assert_eq!(header.runner_name, spec.runner_name);
        assert_eq!(header.description, spec.description);
        let artifact = header.artifact.as_ref().expect("artifact");
        let digest = ArtifactDigest::of_bytes(&bytes);
        assert_eq!(artifact.version, spec.version);
        assert_eq!(artifact.variant, spec.variant);
        assert_eq!(artifact.file_name, spec.file_name);
        assert_eq!(artifact.size, digest.size);
        assert_eq!(artifact.sha256, digest.sha256);
        assert_eq!(chunk_sizes(&seen.install_messages), vec![MIB, MIB, MIB / 2]);
        assert_eq!(joined_chunks(&seen.install_messages), bytes);
        assert_eq!(
            seen.install_metadata[0]
                .get("user_id")
                .and_then(|v| v.to_str().ok()),
            Some("tester")
        );
        assert!(seen.install_metadata[0].get("grpc-timeout").is_none());
    }
    server.stop().await;
}

#[tokio::test]
async fn a_file_of_exactly_one_chunk_is_sent_in_one_chunk() {
    let service = MockPluginService::new(InstallBehavior::Accept);
    let seen = service.seen.clone();
    let server = start(service).await;

    install_bytes(
        &server.client,
        &HashMap::new(),
        &spec(),
        patterned_bytes(MIB),
        None,
    )
    .await
    .expect("install");

    assert_eq!(
        chunk_sizes(&seen.lock().unwrap().install_messages),
        vec![MIB]
    );
    server.stop().await;
}

#[tokio::test]
async fn one_byte_over_a_chunk_is_sent_in_two_chunks() {
    let service = MockPluginService::new(InstallBehavior::Accept);
    let seen = service.seen.clone();
    let server = start(service).await;

    install_bytes(
        &server.client,
        &HashMap::new(),
        &spec(),
        patterned_bytes(MIB + 1),
        None,
    )
    .await
    .expect("install");

    assert_eq!(
        chunk_sizes(&seen.lock().unwrap().install_messages),
        vec![MIB, 1]
    );
    server.stop().await;
}

#[tokio::test]
async fn an_empty_file_is_refused_without_calling_the_server() {
    let service = MockPluginService::new(InstallBehavior::Accept);
    let seen = service.seen.clone();
    let server = start(service).await;

    let err = install_bytes(&server.client, &HashMap::new(), &spec(), vec![], None)
        .await
        .expect_err("empty file");

    assert!(
        matches!(err, PluginServiceError::InvalidInput(_)),
        "{err:?}"
    );
    assert!(seen.lock().unwrap().install_metadata.is_empty());
    server.stop().await;
}

#[tokio::test]
async fn install_file_sends_the_same_messages_as_install_bytes() {
    let bytes = patterned_bytes(MIB + 123);
    let file = tempfile::NamedTempFile::new().unwrap();
    std::fs::write(file.path(), &bytes).unwrap();

    let from_bytes = MockPluginService::new(InstallBehavior::Accept);
    let from_file = MockPluginService::new(InstallBehavior::Accept);
    let (seen_bytes, seen_file) = (from_bytes.seen.clone(), from_file.seen.clone());
    let (server_bytes, server_file) = (start(from_bytes).await, start(from_file).await);

    install_bytes(&server_bytes.client, &HashMap::new(), &spec(), bytes, None)
        .await
        .expect("install bytes");
    install_file(
        &server_file.client,
        &HashMap::new(),
        &spec(),
        file.path(),
        None,
    )
    .await
    .expect("install file");

    assert_eq!(
        seen_bytes.lock().unwrap().install_messages,
        seen_file.lock().unwrap().install_messages
    );
    server_bytes.stop().await;
    server_file.stop().await;
}

#[tokio::test]
async fn install_file_of_a_missing_file_is_an_io_error() {
    let service = MockPluginService::new(InstallBehavior::Accept);
    let server = start(service).await;
    let dir = tempfile::tempdir().unwrap();

    let err = install_file(
        &server.client,
        &HashMap::new(),
        &spec(),
        &dir.path().join("missing.so"),
        None,
    )
    .await
    .expect_err("missing file");

    assert!(matches!(err, PluginServiceError::Io(_)), "{err:?}");
    server.stop().await;
}

#[tokio::test]
async fn a_server_rejection_carries_its_reason() {
    let server = start(MockPluginService::new(InstallBehavior::RejectNameTaken)).await;

    let err = install_bytes(
        &server.client,
        &HashMap::new(),
        &spec(),
        vec![1, 2, 3],
        None,
    )
    .await
    .expect_err("rejected");

    assert!(
        matches!(
            err,
            PluginServiceError::Rejected {
                reason: PluginInstallErrorReason::RunnerNameTaken,
                ..
            }
        ),
        "{err:?}"
    );
    server.stop().await;
}

/// Yields some bytes, then fails, like a file that becomes unreadable.
struct FailingReader {
    sent: bool,
}

impl AsyncRead for FailingReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
        buf: &mut tokio::io::ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        if self.sent {
            Poll::Ready(Err(std::io::Error::other("disk gone")))
        } else {
            self.sent = true;
            buf.put_slice(&[7; 10]);
            Poll::Ready(Ok(()))
        }
    }
}

#[tokio::test]
async fn a_read_error_is_reported_instead_of_the_servers_answer() {
    let server = start(MockPluginService::new(InstallBehavior::Accept)).await;
    let digest = ArtifactDigest {
        size: 100,
        sha256: "0".repeat(64),
    };

    let err = install_from_reader(
        &server.client,
        &HashMap::new(),
        &spec(),
        digest,
        FailingReader { sent: false },
        None,
    )
    .await
    .expect_err("read error");

    assert!(
        matches!(&err, PluginServiceError::Io(e) if e.to_string() == "disk gone"),
        "{err:?}"
    );
    server.stop().await;
}

#[tokio::test]
async fn an_expired_install_is_reported_as_possibly_completed() {
    let service = MockPluginService::new(InstallBehavior::Hang);
    let seen = service.seen.clone();
    // Not stopped: graceful shutdown would wait for the hung handler.
    let server = start(service).await;

    let started = std::time::Instant::now();
    let err = install_bytes(
        &server.client,
        &HashMap::new(),
        &spec(),
        vec![1, 2, 3],
        Some(Duration::from_millis(200)),
    )
    .await
    .expect_err("expired");

    assert!(started.elapsed() < Duration::from_secs(4));
    assert!(err.outcome_may_have_completed(), "{err:?}");
    assert!(
        seen.lock().unwrap().install_metadata[0]
            .get("grpc-timeout")
            .is_some()
    );
}

#[tokio::test]
async fn get_capabilities_returns_the_servers_answer() {
    let server = start(MockPluginService::new(InstallBehavior::Accept)).await;

    let capabilities = get_capabilities(&server.client, &HashMap::new())
        .await
        .expect("capabilities");

    assert_eq!(capabilities, sample_capabilities());
    server.stop().await;
}

#[tokio::test]
async fn the_connection_auth_token_reaches_the_server_without_request_metadata() {
    let service = MockPluginService::new(InstallBehavior::Accept);
    let seen = service.seen.clone();
    let server = start(service).await;
    let client = server
        .client
        .clone()
        .with_auth_token("connection-token")
        .expect("valid token");

    get_capabilities(&client, &HashMap::new())
        .await
        .expect("capabilities");
    install_bytes(&client, &HashMap::new(), &spec(), vec![1], None)
        .await
        .expect("install");

    {
        let seen = seen.lock().unwrap();
        for metadata in [&seen.capabilities_metadata[0], &seen.install_metadata[0]] {
            assert_eq!(
                metadata
                    .get(AUTH_METADATA_KEY)
                    .and_then(|v| v.to_str().ok()),
                Some("connection-token")
            );
        }
    }
    server.stop().await;
}

#[tokio::test]
async fn a_shorter_connection_timeout_cuts_the_install_short() {
    // Not stopped: graceful shutdown would wait for the hung handler.
    let server = start(MockPluginService::new(InstallBehavior::Hang)).await;
    let client = JobworkerpClient::new(server.endpoint.clone(), Some(Duration::from_millis(200)))
        .await
        .expect("connect");

    let started = std::time::Instant::now();
    let err = install_bytes(
        &client,
        &HashMap::new(),
        &spec(),
        vec![1, 2, 3],
        Some(Duration::from_secs(30)),
    )
    .await
    .expect_err("cut by the connection timeout");

    assert!(started.elapsed() < Duration::from_secs(4));
    assert!(err.outcome_may_have_completed(), "{err:?}");
}

#[tokio::test]
async fn an_empty_connection_token_reaches_the_server_as_an_empty_header() {
    let service = MockPluginService::new(InstallBehavior::Accept);
    let seen = service.seen.clone();
    let server = start(service).await;
    let client = server
        .client
        .clone()
        .with_auth_token("")
        .expect("valid token");

    get_capabilities(&client, &HashMap::new())
        .await
        .expect("capabilities");

    assert_eq!(
        seen.lock().unwrap().capabilities_metadata[0]
            .get(AUTH_METADATA_KEY)
            .and_then(|v| v.to_str().ok()),
        Some("")
    );
    server.stop().await;
}

#[tokio::test]
async fn find_installed_list_reads_the_whole_stream() {
    let mut service = MockPluginService::new(InstallBehavior::Accept);
    service.list_items = vec![sample_installed("a"), sample_installed("b")];
    let server = start(service).await;

    let list = find_installed_list(&server.client, &HashMap::new())
        .await
        .expect("list");

    assert_eq!(list, vec![sample_installed("a"), sample_installed("b")]);
    server.stop().await;
}

#[tokio::test]
async fn find_installed_list_reports_an_error_in_the_middle_of_the_stream() {
    let mut service = MockPluginService::new(InstallBehavior::Accept);
    service.list_items = vec![sample_installed("a")];
    service.list_fails_after_items = true;
    let server = start(service).await;

    let err = find_installed_list(&server.client, &HashMap::new())
        .await
        .expect_err("broken stream");

    assert_eq!(err.code(), Some(tonic::Code::Internal));
    server.stop().await;
}

#[tokio::test]
async fn uninstall_passes_force_and_reports_not_found() {
    let server = start(MockPluginService::new(InstallBehavior::Accept)).await;

    let removed = uninstall(&server.client, &HashMap::new(), "installed", true)
        .await
        .expect("uninstall");
    assert_eq!(removed.removed_runner_id, Some(RunnerId { value: 2 }));

    let err = uninstall(&server.client, &HashMap::new(), "absent", false)
        .await
        .expect_err("not found");
    assert!(
        matches!(
            err,
            PluginServiceError::Rejected {
                reason: PluginInstallErrorReason::PluginNotFound,
                ..
            }
        ),
        "{err:?}"
    );
    server.stop().await;
}

fn capabilities(enabled: bool) -> PluginInstallCapabilities {
    PluginInstallCapabilities {
        enabled,
        max_file_bytes: 1000,
        free_bytes: Some(500),
        ..sample_capabilities()
    }
}

#[test]
fn an_install_within_the_limits_passes_the_check() {
    assert_eq!(check_capabilities(&capabilities(true), 500), Ok(()));
}

#[test]
fn an_install_is_refused_when_the_server_does_not_accept_installs() {
    let mut c = capabilities(false);
    c.unavailable_reason = Some(PluginInstallUnavailableReason::Disabled as i32);
    let refusal = check_capabilities(&c, 1).unwrap_err();
    assert_eq!(refusal, InstallRefusal::Disabled);
    assert!(refusal.to_string().contains("PLUGIN_INSTALL_ENABLED"));

    c.unavailable_reason = Some(PluginInstallUnavailableReason::Scalable as i32);
    let refusal = check_capabilities(&c, 1).unwrap_err();
    assert_eq!(refusal, InstallRefusal::Scalable);
    assert!(refusal.to_string().contains("Scalable"));

    c.unavailable_reason = None;
    assert_eq!(check_capabilities(&c, 1), Err(InstallRefusal::Unavailable));
}

#[test]
fn an_install_larger_than_the_server_limit_is_refused() {
    let c = PluginInstallCapabilities {
        free_bytes: None,
        ..capabilities(true)
    };
    assert_eq!(check_capabilities(&c, 1000), Ok(()));
    let refusal = check_capabilities(&c, 1001).unwrap_err();
    assert_eq!(
        refusal,
        InstallRefusal::TooLarge {
            size: 1001,
            max_file_bytes: 1000
        }
    );
    let text = refusal.to_string();
    assert!(text.contains("1001") && text.contains("1000"), "{text}");
}

#[test]
fn an_install_larger_than_the_free_space_is_refused() {
    let refusal = check_capabilities(&capabilities(true), 501).unwrap_err();
    assert_eq!(
        refusal,
        InstallRefusal::NoSpace {
            size: 501,
            free_bytes: 500
        }
    );
    let text = refusal.to_string();
    assert!(text.contains("501") && text.contains("500"), "{text}");
}
