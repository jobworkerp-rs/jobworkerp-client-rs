// plugin: install plugin libraries on a running server through PluginService.
// See docs/plugin-install.md.

pub mod display;

use crate::{
    client::{
        JobworkerpClient,
        plugin::{self, PluginInstallErrorReason, PluginInstallSpec, PluginServiceError},
    },
    display::{DisplayFormat, DisplayOptions, utils::supports_color, visualize_rows},
};
use clap::Parser;
use display::{capabilities_to_json, install_response_to_json, installed_plugin_to_json};
use std::{collections::HashMap, path::PathBuf, time::Duration};

#[derive(Parser, Debug)]
pub struct PluginArg {
    #[clap(subcommand)]
    pub cmd: PluginCommand,
}

#[derive(Parser, Debug)]
pub enum PluginCommand {
    /// Show whether the server accepts plugin installs, and what it accepts
    Capabilities {
        #[clap(long, value_enum, default_value = "card")]
        format: DisplayFormat,
        #[clap(long)]
        no_truncate: bool,
    },
    /// List the plugins installed through PluginService
    List {
        #[clap(long, value_enum, default_value = "table")]
        format: DisplayFormat,
        #[clap(long)]
        no_truncate: bool,
    },
    /// Install a V2 plugin library as a runner, or switch an installed plugin to another version
    Install(InstallArgs),
    /// Remove an installed plugin's runner and files
    Uninstall {
        #[clap(long)]
        plugin_id: String,
        /// Remove the runner even if workers or function sets use it
        #[clap(long)]
        force: bool,
    },
}

#[derive(clap::Args, Debug)]
pub struct InstallArgs {
    /// Plugin library file (.so / .dylib)
    #[clap(short, long)]
    pub file: PathBuf,
    /// ID identifying the plugin across versions ([a-z0-9._-], 1 to 64 characters)
    #[clap(long)]
    pub plugin_id: String,
    /// Runner name; keep it the same across versions
    #[clap(long)]
    pub runner_name: String,
    /// Release version of the plugin (e.g. 1.2.0)
    #[clap(long)]
    pub version: String,
    /// Build variant of the release (e.g. cpu, cuda12)
    #[clap(long)]
    pub variant: String,
    /// Runner description
    #[clap(long, default_value = "")]
    pub description: String,
    /// File name to install as (defaults to the name of --file)
    #[clap(long)]
    pub file_name: Option<String>,
    /// Deadline of the install in seconds (defaults to 60 plus 1 per MiB)
    #[clap(long)]
    pub timeout_sec: Option<u64>,
    #[clap(long, value_enum, default_value = "card")]
    pub format: DisplayFormat,
    #[clap(long)]
    pub no_truncate: bool,
}

impl PluginCommand {
    /// Fails, so that the process exits with an error, when the server refuses
    /// the call or cannot be reached.
    pub async fn execute(
        &self,
        client: &JobworkerpClient,
        metadata: &HashMap<String, String>,
    ) -> anyhow::Result<()> {
        self.run(client, metadata)
            .await
            .map_err(|e| anyhow::anyhow!(e.describe()))
    }

    async fn run(
        &self,
        client: &JobworkerpClient,
        metadata: &HashMap<String, String>,
    ) -> Result<(), PluginCommandError> {
        match self {
            Self::Capabilities {
                format,
                no_truncate,
            } => {
                let c = plugin::get_capabilities(client, metadata)
                    .await
                    .map_err(|e| PluginCommandError::service(e, Operation::ReadOnly))?;
                print_rows(&[capabilities_to_json(&c, *format)], *format, *no_truncate);
                Ok(())
            }
            Self::List {
                format,
                no_truncate,
            } => {
                let list = plugin::find_installed_list(client, metadata)
                    .await
                    .map_err(|e| PluginCommandError::service(e, Operation::ReadOnly))?;
                if list.is_empty() && !matches!(format, DisplayFormat::Json) {
                    println!("No installed plugins");
                } else {
                    let rows: Vec<_> = list
                        .iter()
                        .map(|p| installed_plugin_to_json(p, *format))
                        .collect();
                    print_rows(&rows, *format, *no_truncate);
                }
                Ok(())
            }
            Self::Install(args) => install(args, client, metadata).await,
            Self::Uninstall { plugin_id, force } => {
                let r = plugin::uninstall(client, metadata, plugin_id, *force)
                    .await
                    .map_err(|e| PluginCommandError::service(e, Operation::Uninstall))?;
                match r.removed_runner_id {
                    Some(id) => {
                        println!("Uninstalled {plugin_id} (removed runner id {})", id.value)
                    }
                    None => println!("Uninstalled {plugin_id} (only files were left)"),
                }
                Ok(())
            }
        }
    }
}

async fn install(
    args: &InstallArgs,
    client: &JobworkerpClient,
    metadata: &HashMap<String, String>,
) -> Result<(), PluginCommandError> {
    let file = &args.file;
    let file_name = match &args.file_name {
        Some(name) => name.clone(),
        None => file
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .ok_or_else(|| {
                PluginCommandError::Refused(format!("{} has no file name", file.display()))
            })?,
    };
    let file_error = |source| PluginCommandError::File {
        path: file.clone(),
        source,
    };
    // The size alone decides a refusal; hashing a large file waits until then.
    let size = tokio::fs::metadata(file).await.map_err(file_error)?.len();
    let capabilities = plugin::get_capabilities(client, metadata)
        .await
        .map_err(|e| PluginCommandError::service(e, Operation::ReadOnly))?;
    plugin::check_capabilities(&capabilities, size).map_err(PluginCommandError::NotAccepted)?;

    let spec = PluginInstallSpec {
        plugin_id: args.plugin_id.clone(),
        runner_name: args.runner_name.clone(),
        description: args.description.clone(),
        version: args.version.clone(),
        variant: args.variant.clone(),
        file_name,
    };
    let timeout = args.timeout_sec.map_or_else(
        || plugin::default_install_timeout(size),
        Duration::from_secs,
    );
    if let Some(warning) = connection_timeout_warning(client.request_timeout, timeout) {
        eprintln!("{warning}");
    }
    let response = plugin::install_file(client, metadata, &spec, file, Some(timeout))
        .await
        .map_err(|e| match e {
            PluginServiceError::Io(source) => file_error(source),
            e => PluginCommandError::service(e, Operation::Install),
        })?;
    print_rows(
        &[install_response_to_json(&response, args.format)],
        args.format,
        args.no_truncate,
    );
    Ok(())
}

fn print_rows(rows: &[serde_json::Value], format: DisplayFormat, no_truncate: bool) {
    let options = DisplayOptions::new(format)
        .with_color(supports_color())
        .with_no_truncate(no_truncate);
    println!("{}", visualize_rows(rows, &options));
}

/// The global `--timeout` applies to every call and cuts an install at that
/// time, whatever its own deadline: say so rather than leave it unexplained.
fn connection_timeout_warning(
    request_timeout: Option<Duration>,
    install_timeout: Duration,
) -> Option<String> {
    request_timeout
        .filter(|t| *t < install_timeout)
        .map(|t| {
            format!(
                "Warning: --timeout ({t:?}) is shorter than the install deadline ({install_timeout:?}) and cuts the install short"
            )
        })
}

/// What a failed call was doing, which decides the advice for a call cut off
/// without an answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Operation {
    Install,
    Uninstall,
    ReadOnly,
}

impl Operation {
    const fn retry_hint(self) -> Option<&'static str> {
        match self {
            Self::Install => Some("send the same install again"),
            Self::Uninstall => Some("run the uninstall again"),
            Self::ReadOnly => None,
        }
    }
}

#[derive(Debug)]
enum PluginCommandError {
    Service {
        error: PluginServiceError,
        operation: Operation,
    },
    File {
        path: PathBuf,
        source: std::io::Error,
    },
    /// The server's capabilities show that it would refuse the install
    NotAccepted(plugin::InstallRefusal),
    /// Refused before calling the server
    Refused(String),
}

impl PluginCommandError {
    const fn service(error: PluginServiceError, operation: Operation) -> Self {
        Self::Service { error, operation }
    }

    fn describe(&self) -> String {
        match self {
            Self::Service { error, operation } => describe_service_error(error, *operation),
            Self::File { path, source } => {
                format!("cannot read the plugin file {}: {source}", path.display())
            }
            Self::NotAccepted(refusal) => refusal.to_string(),
            Self::Refused(message) => message.clone(),
        }
    }
}

fn describe_service_error(e: &PluginServiceError, operation: Operation) -> String {
    let mut lines = vec![e.to_string()];
    if let PluginServiceError::Rejected {
        reason: PluginInstallErrorReason::InUse(usage),
        ..
    } = e
    {
        lines.extend(describe_usage(
            "worker(s)",
            &usage.workers,
            usage.worker_count,
        ));
        lines.extend(describe_usage(
            "function set(s)",
            &usage.function_sets,
            usage.function_set_count,
        ));
        lines.push("Pass --force to remove the runner anyway.".to_string());
    }
    if e.outcome_may_have_completed()
        && let Some(retry) = operation.retry_hint()
    {
        lines.push(format!(
            "The server may still have completed the call: check with `plugin list`, or {retry}."
        ));
    }
    if e.code() == Some(tonic::Code::Unauthenticated) {
        lines.push(crate::command::AUTH_HINT.to_string());
    }
    lines.join("\n")
}

fn describe_usage(kind: &str, names: &[String], count: Option<u64>) -> Option<String> {
    let count = count.unwrap_or(names.len() as u64);
    (count > 0 || !names.is_empty())
        .then(|| format!("Used by {count} {kind}: {}", names.join(", ")))
}

#[cfg(test)]
mod tests;
