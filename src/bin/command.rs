// command line function to interact with jobworkerp grpc api (CRUD)
// arguments:
//
// command: jobworkerp-client
//
// subcommands:
// - runner
// - worker
// - job
// - job_result
//
// subcommands arguments:
// - runner: find, delete, count
// - worker: create, find, update, delete, count
// - job: create, find, delete, count
// - job_result: find, delete, count
//
// options:
// common:
// -a, --address <address> grpc server address
// -t, --timeout <timeout> request timeout
// --offset <offset> offset of the list (for list)
// --limit <limit> limit of the list (for list)
//
//
//
// as job_result: valid commands are find, list, delete
// -i, --id <id> id of the job

use clap::Parser;
use command_utils::util::tracing::LoggingConfig;
use jobworkerp_client::{
    client::JobworkerpClient,
    command::{
        function::FunctionArg, function_set::FunctionSetArg, job::JobArg, job_result::JobResultArg,
        job_status::JobStatusArg, manifest::ManifestArg, plugin::PluginArg, runner::RunnerArg,
        worker::WorkerArg, worker_instance::WorkerInstanceArg,
    },
};
use std::{collections::HashMap, sync::Arc, time::Duration};

#[derive(Parser, Debug)]
// The release checks that `--version` reports the binary's file name.
#[clap(name = env!("CARGO_BIN_NAME"), version, author)]
struct Opts {
    #[clap(short, long, default_value = "http://localhost:9000")]
    address: String,
    #[clap(short, long)]
    timeout: Option<u64>,
    #[clap(subcommand)]
    subcmd: SubCommand,
}

#[derive(Parser, Debug)]
pub(crate) enum SubCommand {
    Runner(RunnerArg),
    Worker(WorkerArg),
    Function(FunctionArg),
    FunctionSet(FunctionSetArg),
    Job(JobArg),
    JobResult(JobResultArg),
    JobStatus(JobStatusArg),
    WorkerInstance(WorkerInstanceArg),
    Manifest(ManifestArg),
    Plugin(PluginArg),
}

#[tokio::main]
async fn main() {
    dotenvy::dotenv().ok();
    // Parsed before logging starts, so that --version and --help (which exit
    // here) neither log nor create a log file.
    let opts: Opts = Opts::parse();
    // node specific str (based on ip)
    let log_filename = command_utils::util::tracing::create_filename_with_ip_postfix(
        env!("CARGO_BIN_NAME"),
        "log",
    );
    let conf = command_utils::util::tracing::load_tracing_config_from_env().unwrap_or_default();
    command_utils::util::tracing::tracing_init(LoggingConfig {
        file_name: Some(log_filename),
        ..conf
    })
    .await
    .unwrap();
    let session_id = std::env::var("SESSION_ID").unwrap_or_else(|_| {
        tracing::info!("SESSION_ID not set, generating a new one");
        uuid::Uuid::new_v4().to_string()
    });
    let user_id = std::env::var("USER_ID").unwrap_or_else(|_| "unknown".to_string());
    let metadata = HashMap::from([
        ("session_id".to_string(), session_id),
        ("user_id".to_string(), user_id),
    ]);

    let address = opts.address.clone();
    let timeout = opts.timeout.map(Duration::from_millis);
    let client = JobworkerpClient::new(address, timeout).await.unwrap();
    // Sent with every request, for a server that sets AUTH_TOKEN.
    let client = auth_token_from_env(std::env::var("AUTH_TOKEN"))
        .and_then(|token| match token {
            Some(token) => client.with_auth_token(&token),
            None => Ok(client),
        })
        .unwrap_or_else(|e| fail(&e.context("AUTH_TOKEN")));
    // `Job` and `Plugin` fail the process's exit code: workflow execution errors and refused
    // installs must be visible to scripts/CI invoking this CLI, whereas most other subcommands
    // report their own errors inline.
    let execution_error = match opts.subcmd {
        SubCommand::Job(cmd) => cmd.cmd.execute(&client, Arc::new(metadata)).await.err(),
        SubCommand::Plugin(cmd) => cmd.cmd.execute(&client, &metadata).await.err(),
        SubCommand::Runner(cmd) => {
            cmd.cmd.execute(&client, &metadata).await;
            None
        }
        SubCommand::Worker(cmd) => {
            cmd.cmd.execute(&client, &metadata).await;
            None
        }
        SubCommand::Function(cmd) => {
            cmd.cmd.execute(&client, &metadata).await;
            None
        }
        SubCommand::FunctionSet(cmd) => {
            cmd.cmd.execute(&client, &metadata).await;
            None
        }
        SubCommand::JobResult(cmd) => {
            cmd.cmd.execute(&client, &metadata).await;
            None
        }
        SubCommand::JobStatus(cmd) => {
            cmd.cmd.execute(&client, &metadata).await;
            None
        }
        SubCommand::WorkerInstance(cmd) => {
            cmd.cmd.execute(&client, &metadata).await;
            None
        }
        SubCommand::Manifest(cmd) => {
            cmd.cmd.execute(&client, &metadata).await;
            None
        }
    };
    if let Some(error) = execution_error {
        fail(&error);
    }
    command_utils::util::tracing::shutdown_tracer_provider();
}

/// Exits with status 1 after shutting tracing down, so that no log is lost.
fn fail(error: &anyhow::Error) -> ! {
    command_utils::util::tracing::shutdown_tracer_provider();
    eprintln!("{error:#}");
    std::process::exit(1);
}

/// `AUTH_TOKEN` as read from the environment: unset means no token, while a
/// value that is not UTF-8 is an error rather than silently sending nothing.
fn auth_token_from_env(var: Result<String, std::env::VarError>) -> anyhow::Result<Option<String>> {
    match var {
        Ok(token) => Ok(Some(token)),
        Err(std::env::VarError::NotPresent) => Ok(None),
        // The value itself is not shown: it is a credential.
        Err(std::env::VarError::NotUnicode(_)) => Err(anyhow::anyhow!("not valid UTF-8")),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

    #[test]
    fn an_unset_auth_token_means_no_token() {
        assert_eq!(
            auth_token_from_env(Err(std::env::VarError::NotPresent)).unwrap(),
            None
        );
    }

    #[test]
    fn a_set_auth_token_is_used_even_when_empty() {
        assert_eq!(
            auth_token_from_env(Ok("t".to_string())).unwrap(),
            Some("t".to_string())
        );
        assert_eq!(
            auth_token_from_env(Ok(String::new())).unwrap(),
            Some(String::new())
        );
    }

    #[test]
    fn a_non_utf8_auth_token_is_an_error_that_does_not_show_it() {
        let err = auth_token_from_env(Err(std::env::VarError::NotUnicode("secret".into())))
            .unwrap_err()
            .to_string();
        assert!(err.contains("UTF-8"), "{err}");
        assert!(!err.contains("secret"), "{err}");
    }

    #[test]
    fn version_follows_the_package_version() {
        assert_eq!(
            Opts::command().get_version(),
            Some(env!("CARGO_PKG_VERSION"))
        );
    }

    #[test]
    fn author_follows_the_package_authors() {
        assert_eq!(Opts::command().get_author(), Some("sutr-app"));
    }
}
