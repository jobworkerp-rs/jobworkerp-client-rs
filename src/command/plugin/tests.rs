use super::*;
use crate::{client::plugin::PluginUsage, error::ClientError};

#[derive(Parser, Debug)]
struct TestRoot {
    #[clap(subcommand)]
    cmd: PluginCommand,
}

fn parse(args: &[&str]) -> PluginCommand {
    TestRoot::parse_from(std::iter::once("test").chain(args.iter().copied())).cmd
}

#[test]
fn install_parses_required_and_default_arguments() {
    let cmd = parse(&[
        "install",
        "--file",
        "./target/libhello.so",
        "--plugin-id",
        "hello",
        "--runner-name",
        "Hello",
        "--version",
        "1.0.0",
        "--variant",
        "cpu",
    ]);
    let PluginCommand::Install(args) = cmd else {
        panic!("unexpected {cmd:?}");
    };
    assert_eq!(args.file, PathBuf::from("./target/libhello.so"));
    assert_eq!(args.plugin_id, "hello");
    assert_eq!(args.runner_name, "Hello");
    assert_eq!(args.version, "1.0.0");
    assert_eq!(args.variant, "cpu");
    assert_eq!(args.description, "");
    assert_eq!(args.file_name, None);
    assert_eq!(args.timeout_sec, None);
    assert!(matches!(args.format, DisplayFormat::Card));
    assert!(!args.no_truncate);
}

#[test]
fn install_parses_optional_arguments() {
    let cmd = parse(&[
        "install",
        "-f",
        "lib.so",
        "--plugin-id",
        "hello",
        "--runner-name",
        "Hello",
        "--version",
        "1.0.0",
        "--variant",
        "cuda12",
        "--description",
        "Hello 1.0.0",
        "--file-name",
        "libhello.so",
        "--timeout-sec",
        "300",
        "--format",
        "json",
    ]);
    let PluginCommand::Install(args) = cmd else {
        panic!("unexpected {cmd:?}");
    };
    assert_eq!(args.description, "Hello 1.0.0");
    assert_eq!(args.file_name.as_deref(), Some("libhello.so"));
    assert_eq!(args.timeout_sec, Some(300));
    assert!(matches!(args.format, DisplayFormat::Json));
}

#[test]
fn install_requires_the_plugin_identity() {
    let err = TestRoot::try_parse_from(["test", "install", "--file", "lib.so"]).unwrap_err();
    assert_eq!(err.kind(), clap::error::ErrorKind::MissingRequiredArgument);
}

#[test]
fn uninstall_defaults_to_not_forcing() {
    let cmd = parse(&["uninstall", "--plugin-id", "hello"]);
    assert!(matches!(
        cmd,
        PluginCommand::Uninstall { ref plugin_id, force: false } if plugin_id == "hello"
    ));
    let cmd = parse(&["uninstall", "--plugin-id", "hello", "--force"]);
    assert!(matches!(cmd, PluginCommand::Uninstall { force: true, .. }));
}

#[test]
fn list_and_capabilities_default_formats() {
    assert!(matches!(
        parse(&["list"]),
        PluginCommand::List {
            format: DisplayFormat::Table,
            no_truncate: false
        }
    ));
    assert!(matches!(
        parse(&["capabilities"]),
        PluginCommand::Capabilities {
            format: DisplayFormat::Card,
            ..
        }
    ));
    assert!(TestRoot::try_parse_from(["test", "list", "--format", "xml"]).is_err());
}

#[test]
fn in_use_lists_what_uses_the_runner_and_suggests_force() {
    let e = PluginServiceError::Rejected {
        code: tonic::Code::FailedPrecondition,
        reason: PluginInstallErrorReason::InUse(PluginUsage {
            workers: vec!["w1".to_string(), "w2".to_string()],
            function_sets: vec![],
            worker_count: Some(25),
            function_set_count: Some(0),
        }),
        message: "in use".to_string(),
    };
    let text = describe_service_error(&e, Operation::Uninstall);
    assert!(text.contains("IN_USE"), "{text}");
    assert!(text.contains("25 worker(s): w1, w2"), "{text}");
    assert!(!text.contains("function set(s)"), "{text}");
    assert!(text.contains("--force"), "{text}");
}

fn expired() -> PluginServiceError {
    PluginServiceError::Client {
        code: tonic::Code::DeadlineExceeded,
        error: ClientError::TimeoutError("late".to_string()),
    }
}

#[test]
fn an_expired_install_suggests_checking_or_resending_the_install() {
    let text = describe_service_error(&expired(), Operation::Install);
    assert!(text.contains("plugin list"), "{text}");
    assert!(text.contains("send the same install again"), "{text}");
}

#[test]
fn an_expired_uninstall_suggests_checking_or_running_the_uninstall_again() {
    let text = describe_service_error(&expired(), Operation::Uninstall);
    assert!(text.contains("plugin list"), "{text}");
    assert!(text.contains("run the uninstall again"), "{text}");
    assert!(!text.contains("send the same install"), "{text}");
}

#[test]
fn an_expired_read_only_call_gives_no_completion_hint() {
    let text = describe_service_error(&expired(), Operation::ReadOnly);
    assert_eq!(text, expired().to_string());
}

#[test]
fn a_capability_refusal_is_described_by_its_reason() {
    let e = PluginCommandError::NotAccepted(plugin::InstallRefusal::NoSpace {
        size: 2,
        free_bytes: 1,
    });
    assert_eq!(
        e.describe(),
        plugin::InstallRefusal::NoSpace {
            size: 2,
            free_bytes: 1
        }
        .to_string()
    );
}

#[test]
fn a_file_error_names_the_file() {
    let e = PluginCommandError::File {
        path: PathBuf::from("/tmp/libmissing.so"),
        source: std::io::Error::from(std::io::ErrorKind::NotFound),
    };
    let text = e.describe();
    assert!(text.contains("/tmp/libmissing.so"), "{text}");
}

#[test]
fn a_connection_timeout_shorter_than_the_install_deadline_is_warned_about() {
    let warning =
        connection_timeout_warning(Some(Duration::from_secs(30)), Duration::from_secs(600))
            .expect("warning");
    assert!(
        warning.contains("30") && warning.contains("600"),
        "{warning}"
    );
    assert_eq!(
        connection_timeout_warning(Some(Duration::from_secs(600)), Duration::from_secs(600)),
        None
    );
    assert_eq!(
        connection_timeout_warning(None, Duration::from_secs(600)),
        None
    );
    let sub_second =
        connection_timeout_warning(Some(Duration::from_millis(500)), Duration::from_secs(60))
            .expect("warning");
    assert!(sub_second.contains("500ms"), "{sub_second}");
}

#[test]
fn an_unauthenticated_call_shows_the_auth_hint() {
    let e = PluginServiceError::from_status(tonic::Status::unauthenticated("no token"));
    let text = describe_service_error(&e, Operation::ReadOnly);
    assert!(text.contains("no token"), "{text}");
    assert!(text.contains(crate::command::AUTH_HINT), "{text}");
}

#[test]
fn other_errors_are_shown_as_they_are() {
    let e = PluginServiceError::Rejected {
        code: tonic::Code::FailedPrecondition,
        reason: PluginInstallErrorReason::LoadFailed,
        message: "undefined symbol".to_string(),
    };
    assert_eq!(
        describe_service_error(&e, Operation::Install),
        e.to_string()
    );
}
