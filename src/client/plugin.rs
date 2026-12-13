//! Client of `jobworkerp.service.PluginService`: install plugin libraries on a
//! running server and register them as runners.

pub mod error;

pub use error::{
    PLUGIN_INSTALL_ERROR_DOMAIN, PluginInstallErrorReason, PluginServiceError, PluginUsage,
};

use crate::client::JobworkerpClient;
use crate::command::to_request;
use crate::jobworkerp::{
    data::{InstalledPlugin, PluginArtifact, PluginInstallCapabilities},
    service::{
        FindInstalledPluginListRequest, GetPluginInstallCapabilitiesRequest, InstallPluginHeader,
        InstallPluginRequest, InstallPluginResponse, UninstallPluginRequest,
        UninstallPluginResponse, install_plugin_request,
    },
};
use futures::StreamExt;
use sha2::{Digest, Sha256};
use std::{
    collections::HashMap,
    path::Path,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::io::{AsyncRead, AsyncReadExt};

/// Largest `chunk` the server accepts in one `InstallPluginRequest`.
pub const PLUGIN_INSTALL_CHUNK_SIZE: usize = 1024 * 1024;

/// What is installed: the fields of `InstallPluginHeader` other than the
/// file's size and digest, which are computed from the file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PluginInstallSpec {
    pub plugin_id: String,
    pub runner_name: String,
    pub description: String,
    pub version: String,
    pub variant: String,
    pub file_name: String,
}

/// Size and lowercase hex SHA-256 of a plugin file.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArtifactDigest {
    pub size: u64,
    pub sha256: String,
}

impl ArtifactDigest {
    #[must_use]
    pub fn of_bytes(bytes: &[u8]) -> Self {
        Self {
            size: bytes.len() as u64,
            sha256: to_lower_hex(&Sha256::digest(bytes)),
        }
    }

    /// Hashes on a blocking thread so that a large file does not hold up the
    /// async runtime.
    pub async fn of_file(path: &Path) -> std::io::Result<Self> {
        let path = path.to_path_buf();
        tokio::task::spawn_blocking(move || {
            use std::io::Read;
            let mut file = std::fs::File::open(path)?;
            let mut hasher = Sha256::new();
            let mut size = 0u64;
            let mut buf = vec![0u8; PLUGIN_INSTALL_CHUNK_SIZE];
            loop {
                let n = file.read(&mut buf)?;
                if n == 0 {
                    break;
                }
                hasher.update(&buf[..n]);
                size += n as u64;
            }
            Ok(Self {
                size,
                sha256: to_lower_hex(&hasher.finalize()),
            })
        })
        .await
        .map_err(std::io::Error::other)?
    }
}

fn to_lower_hex(bytes: &[u8]) -> String {
    use std::fmt::Write;
    bytes
        .iter()
        .fold(String::with_capacity(bytes.len() * 2), |mut s, b| {
            let _ = write!(s, "{b:02x}");
            s
        })
}

/// Deadline for an install: a minute for the server to verify and load the
/// plugin, plus a second per MiB to send it.
#[must_use]
pub fn default_install_timeout(size: u64) -> Duration {
    Duration::from_secs(60 + size.div_ceil(PLUGIN_INSTALL_CHUNK_SIZE as u64))
}

fn request_with<T>(
    metadata: &HashMap<String, String>,
    message: T,
) -> Result<tonic::Request<T>, PluginServiceError> {
    to_request(metadata, message).map_err(|e| PluginServiceError::InvalidInput(format!("{e:#}")))
}

pub async fn get_capabilities(
    client: &JobworkerpClient,
    metadata: &HashMap<String, String>,
) -> Result<PluginInstallCapabilities, PluginServiceError> {
    let request = request_with(metadata, GetPluginInstallCapabilitiesRequest {})?;
    client
        .plugin_client()
        .await
        .get_capabilities(request)
        .await
        .map(tonic::Response::into_inner)
        .map_err(PluginServiceError::from_status)
}

/// Reads the whole stream; an error in the middle fails the call rather than
/// returning a partial list.
pub async fn find_installed_list(
    client: &JobworkerpClient,
    metadata: &HashMap<String, String>,
) -> Result<Vec<InstalledPlugin>, PluginServiceError> {
    let request = request_with(metadata, FindInstalledPluginListRequest {})?;
    let mut stream = client
        .plugin_client()
        .await
        .find_installed_list(request)
        .await
        .map_err(PluginServiceError::from_status)?
        .into_inner();
    let mut plugins = Vec::new();
    while let Some(plugin) = stream
        .message()
        .await
        .map_err(PluginServiceError::from_status)?
    {
        plugins.push(plugin);
    }
    Ok(plugins)
}

pub async fn uninstall(
    client: &JobworkerpClient,
    metadata: &HashMap<String, String>,
    plugin_id: &str,
    force: bool,
) -> Result<UninstallPluginResponse, PluginServiceError> {
    let request = request_with(
        metadata,
        UninstallPluginRequest {
            plugin_id: plugin_id.to_string(),
            force,
        },
    )?;
    client
        .plugin_client()
        .await
        .uninstall(request)
        .await
        .map(tonic::Response::into_inner)
        .map_err(PluginServiceError::from_status)
}

pub async fn install_bytes(
    client: &JobworkerpClient,
    metadata: &HashMap<String, String>,
    spec: &PluginInstallSpec,
    bytes: Vec<u8>,
    timeout: Option<Duration>,
) -> Result<InstallPluginResponse, PluginServiceError> {
    let digest = ArtifactDigest::of_bytes(&bytes);
    install_from_reader(
        client,
        metadata,
        spec,
        digest,
        std::io::Cursor::new(bytes),
        timeout,
    )
    .await
}

/// The file is read twice, to hash it and then to send it: if it changes in
/// between, the server refuses the install with `SIZE_MISMATCH` or
/// `SHA256_MISMATCH`.
pub async fn install_file(
    client: &JobworkerpClient,
    metadata: &HashMap<String, String>,
    spec: &PluginInstallSpec,
    path: &Path,
    timeout: Option<Duration>,
) -> Result<InstallPluginResponse, PluginServiceError> {
    let digest = ArtifactDigest::of_file(path).await?;
    let file = tokio::fs::File::open(path).await?;
    install_from_reader(client, metadata, spec, digest, file, timeout).await
}

/// Sends `reader`, whose content `digest` describes, as the plugin file.
///
/// `timeout` bounds the whole call, here and on the server (`grpc-timeout`).
/// A `request_timeout` of the [`JobworkerpClient`] shorter than `timeout`
/// still cuts the call at that time. When the call is cut the server may still
/// finish the install (see [`PluginServiceError::outcome_may_have_completed`]).
pub async fn install_from_reader<R>(
    client: &JobworkerpClient,
    metadata: &HashMap<String, String>,
    spec: &PluginInstallSpec,
    digest: ArtifactDigest,
    reader: R,
    timeout: Option<Duration>,
) -> Result<InstallPluginResponse, PluginServiceError>
where
    R: AsyncRead + Send + Unpin + 'static,
{
    if digest.size == 0 {
        return Err(PluginServiceError::InvalidInput(
            "the plugin file is empty".to_string(),
        ));
    }
    let header = InstallPluginRequest {
        request: Some(install_plugin_request::Request::Header(
            InstallPluginHeader {
                plugin_id: spec.plugin_id.clone(),
                runner_name: spec.runner_name.clone(),
                description: spec.description.clone(),
                artifact: Some(PluginArtifact {
                    version: spec.version.clone(),
                    variant: spec.variant.clone(),
                    file_name: spec.file_name.clone(),
                    size: digest.size,
                    sha256: digest.sha256,
                    installed_at: 0,
                }),
            },
        )),
    };
    // A request stream cannot carry an error: a failed read ends it early, and
    // the error is kept here to report instead of the server's SIZE_MISMATCH.
    let read_error = Arc::new(Mutex::new(None::<std::io::Error>));
    let chunks = chunk_stream(reader, read_error.clone());
    let messages = futures::stream::once(futures::future::ready(header)).chain(chunks);

    let mut request = request_with(metadata, messages)?;
    if let Some(timeout) = timeout {
        request.set_timeout(timeout);
    }
    let result = client.plugin_client().await.install(request).await;

    if let Some(e) = read_error.lock().ok().and_then(|mut slot| slot.take()) {
        return Err(PluginServiceError::Io(e));
    }
    result
        .map(tonic::Response::into_inner)
        .map_err(PluginServiceError::from_status)
}

fn chunk_stream<R>(
    reader: R,
    read_error: Arc<Mutex<Option<std::io::Error>>>,
) -> impl futures::Stream<Item = InstallPluginRequest> + Send + 'static
where
    R: AsyncRead + Send + Unpin + 'static,
{
    futures::stream::unfold(
        (reader, read_error),
        |(mut reader, read_error)| async move {
            // Every chunk but the last is full.
            let mut buf = Vec::with_capacity(PLUGIN_INSTALL_CHUNK_SIZE);
            match (&mut reader)
                .take(PLUGIN_INSTALL_CHUNK_SIZE as u64)
                .read_to_end(&mut buf)
                .await
            {
                Ok(0) => None,
                Ok(_) => {
                    let message = InstallPluginRequest {
                        request: Some(install_plugin_request::Request::Chunk(buf)),
                    };
                    Some((message, (reader, read_error)))
                }
                Err(e) => {
                    if let Ok(mut slot) = read_error.lock() {
                        *slot = Some(e);
                    }
                    None
                }
            }
        },
    )
}

/// Why [`check_capabilities`] refuses an install before sending anything.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum InstallRefusal {
    #[error(
        "this server does not accept plugin installs (PLUGIN_INSTALL_ENABLED is not set on the server)"
    )]
    Disabled,
    #[error(
        "this server does not accept plugin installs (the server runs in the Scalable configuration)"
    )]
    Scalable,
    #[error("this server does not accept plugin installs")]
    Unavailable,
    #[error("the file is {size} bytes, larger than the server's limit of {max_file_bytes} bytes")]
    TooLarge { size: u64, max_file_bytes: u64 },
    #[error(
        "the server's plugin directory has {free_bytes} bytes free, less than the file's {size} bytes"
    )]
    NoSpace { size: u64, free_bytes: u64 },
}

/// Refuses an install the server would refuse, judging from its capabilities
/// and the file size alone, so that nothing is read or sent in vain.
pub fn check_capabilities(c: &PluginInstallCapabilities, size: u64) -> Result<(), InstallRefusal> {
    use crate::jobworkerp::data::PluginInstallUnavailableReason as Reason;

    if !c.enabled {
        return Err(
            match c.unavailable_reason.and_then(|v| Reason::try_from(v).ok()) {
                Some(Reason::Disabled) => InstallRefusal::Disabled,
                Some(Reason::Scalable) => InstallRefusal::Scalable,
                _ => InstallRefusal::Unavailable,
            },
        );
    }
    if size > c.max_file_bytes {
        return Err(InstallRefusal::TooLarge {
            size,
            max_file_bytes: c.max_file_bytes,
        });
    }
    if let Some(free_bytes) = c.free_bytes.filter(|free| size > *free) {
        return Err(InstallRefusal::NoSpace { size, free_bytes });
    }
    Ok(())
}

#[cfg(test)]
mod tests;
