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
        job_status::JobStatusArg, manifest::ManifestArg, runner::RunnerArg, worker::WorkerArg,
        worker_instance::WorkerInstanceArg,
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
    // Only `Job` can fail the process's exit code: workflow execution errors must be visible to
    // scripts/CI invoking this CLI, whereas the other subcommands report their own errors inline.
    let job_execution_error = match opts.subcmd {
        SubCommand::Job(cmd) => cmd.cmd.execute(&client, Arc::new(metadata)).await.err(),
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
    command_utils::util::tracing::shutdown_tracer_provider();
    if let Some(error) = job_execution_error {
        eprintln!("{error:#}");
        std::process::exit(1);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use clap::CommandFactory;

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
