//! The release checks each published binary by running `--version`, which
//! must print exactly "<binary name> <version>". Like `--help`, it must not
//! start logging either, which creates a log file in the working directory.

use std::process::Output;

/// Runs the binary with `arg` in an empty directory, isolated from a log
/// directory or session configured in the caller's environment, and checks
/// that it succeeded without creating any file there.
fn run_without_side_effects(arg: &str) -> Output {
    let dir = tempfile::tempdir().unwrap();
    let output = std::process::Command::new(env!("CARGO_BIN_EXE_jobworkerp-client"))
        .arg(arg)
        .current_dir(dir.path())
        .env_remove("LOG_FILE_DIR")
        .env_remove("SESSION_ID")
        .output()
        .expect("run jobworkerp-client");

    assert!(output.status.success(), "{arg} failed: {output:?}");
    let created: Vec<_> = std::fs::read_dir(dir.path())
        .expect("read the working directory")
        .map(|entry| entry.unwrap().file_name())
        .collect();
    assert!(created.is_empty(), "{arg} created files: {created:?}");
    output
}

#[test]
fn version_prints_only_the_binary_name_and_version() {
    let output = run_without_side_effects("--version");
    assert_eq!(
        String::from_utf8(output.stdout).unwrap(),
        format!("jobworkerp-client {}\n", env!("CARGO_PKG_VERSION"))
    );
}

#[test]
fn help_leaves_the_working_directory_untouched() {
    run_without_side_effects("--help");
}
