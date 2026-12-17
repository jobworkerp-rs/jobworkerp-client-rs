use crate::display::{
    DisplayFormat,
    utils::{format_timestamp, proto_enum_name},
};
use crate::jobworkerp::{
    data::{
        InstalledPlugin, InstalledPluginState, PluginInstallCapabilities,
        PluginInstallUnavailableReason,
    },
    service::InstallPluginResponse,
};
use serde_json::Value as JsonValue;

#[must_use]
pub fn capabilities_to_json(c: &PluginInstallCapabilities, format: DisplayFormat) -> JsonValue {
    let unavailable_reason = c.unavailable_reason.map(|v| {
        proto_enum_name(
            PluginInstallUnavailableReason::try_from(v)
                .ok()
                .map(|r| r.as_str_name()),
            "PLUGIN_INSTALL_UNAVAILABLE_REASON_",
            v,
        )
    });
    let abi = c.abi.as_ref().map(|abi| match format {
        DisplayFormat::Json => serde_json::json!({"major": abi.major, "minor": abi.minor}),
        _ => serde_json::json!(format!("{}.{}", abi.major, abi.minor)),
    });
    // Unset means the server did not probe (or predates the field); an empty
    // list means it found none, so the two stay apart in every format. Only a
    // table folds a list into "[N items]", so only there the names are joined;
    // a card lists them one per line without cutting a long joined string.
    let cuda_libraries = c.cuda_libraries.as_ref().map(|cuda| match format {
        DisplayFormat::Table => serde_json::json!(cuda.loadable.join(", ")),
        DisplayFormat::Card | DisplayFormat::Json => serde_json::json!(cuda.loadable),
    });
    serde_json::json!({
        "enabled": c.enabled,
        "unavailable_reason": unavailable_reason,
        "target": c.target,
        "abi": abi,
        "max_file_bytes": c.max_file_bytes,
        "free_bytes": c.free_bytes,
        "x86_64_level": c.x86_64_level,
        "cuda_libraries": cuda_libraries,
    })
}

/// Flat rather than nested so that a table shows one column per field.
#[must_use]
pub fn installed_plugin_to_json(p: &InstalledPlugin, format: DisplayFormat) -> JsonValue {
    let artifact = p.artifact.as_ref();
    serde_json::json!({
        "plugin_id": p.plugin_id,
        "runner_id": p.runner_id.as_ref().map(|id| id.value),
        "runner_name": p.runner_name,
        "state": proto_enum_name(
            InstalledPluginState::try_from(p.state).ok().map(|s| s.as_str_name()),
            "INSTALLED_PLUGIN_STATE_",
            p.state,
        ),
        "version": artifact.map(|a| &a.version),
        "variant": artifact.map(|a| &a.variant),
        "file_name": artifact.map(|a| &a.file_name),
        "size": artifact.map(|a| a.size),
        "sha256": artifact.map(|a| &a.sha256),
        "installed_at": artifact.map(|a| format_timestamp(a.installed_at, format)),
        "loaded_path": p.loaded_path,
    })
}

#[must_use]
pub fn install_response_to_json(r: &InstallPluginResponse, format: DisplayFormat) -> JsonValue {
    let mut json = r.installed.as_ref().map_or_else(
        || serde_json::json!({}),
        |p| installed_plugin_to_json(p, format),
    );
    let previous = r.previous.as_ref();
    json["updated"] = serde_json::json!(r.updated);
    json["previous_version"] = serde_json::json!(previous.map(|a| &a.version));
    json["previous_variant"] = serde_json::json!(previous.map(|a| &a.variant));
    json["previous_sha256"] = serde_json::json!(previous.map(|a| &a.sha256));
    json
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jobworkerp::data::{CudaLibraries, PluginAbiVersion, PluginArtifact, RunnerId};

    fn artifact(version: &str) -> PluginArtifact {
        PluginArtifact {
            version: version.to_string(),
            variant: "cpu".to_string(),
            file_name: "libhello.so".to_string(),
            size: 2048,
            sha256: "ab".repeat(32),
            installed_at: 1_700_000_000_000,
        }
    }

    fn installed(state: InstalledPluginState) -> InstalledPlugin {
        InstalledPlugin {
            plugin_id: "hello".to_string(),
            runner_id: Some(RunnerId { value: 9 }),
            runner_name: "Hello".to_string(),
            state: state as i32,
            artifact: Some(artifact("1.0.0")),
            loaded_path: None,
        }
    }

    #[test]
    fn enabled_capabilities_show_every_field() {
        let c = PluginInstallCapabilities {
            enabled: true,
            unavailable_reason: None,
            target: "x86_64-unknown-linux-gnu".to_string(),
            abi: Some(PluginAbiVersion { major: 2, minor: 1 }),
            max_file_bytes: 1024,
            free_bytes: Some(4096),
            x86_64_level: Some(3),
            cuda_libraries: Some(CudaLibraries {
                loadable: vec!["libcudart.so.13".to_string(), "libcublas.so.13".to_string()],
            }),
        };
        let json = capabilities_to_json(&c, DisplayFormat::Card);
        assert_eq!(json["enabled"], true);
        assert!(json["unavailable_reason"].is_null());
        assert_eq!(json["target"], "x86_64-unknown-linux-gnu");
        assert_eq!(json["abi"], "2.1");
        assert_eq!(json["max_file_bytes"], 1024);
        assert_eq!(json["free_bytes"], 4096);
        assert_eq!(json["x86_64_level"], 3);
        let libraries = serde_json::json!(["libcudart.so.13", "libcublas.so.13"]);
        assert_eq!(json["cuda_libraries"], libraries);

        let raw = capabilities_to_json(&c, DisplayFormat::Json);
        assert_eq!(raw["abi"], serde_json::json!({"major": 2, "minor": 1}));
        assert_eq!(raw["cuda_libraries"], libraries);

        let table = capabilities_to_json(&c, DisplayFormat::Table);
        assert_eq!(table["cuda_libraries"], "libcudart.so.13, libcublas.so.13");
    }

    #[test]
    fn no_cuda_library_found_differs_from_not_probed() {
        let probed = PluginInstallCapabilities {
            cuda_libraries: Some(CudaLibraries { loadable: vec![] }),
            ..PluginInstallCapabilities::default()
        };
        assert_eq!(
            capabilities_to_json(&probed, DisplayFormat::Table)["cuda_libraries"],
            ""
        );
        for format in [DisplayFormat::Card, DisplayFormat::Json] {
            assert_eq!(
                capabilities_to_json(&probed, format)["cuda_libraries"],
                serde_json::json!([])
            );
        }
        let not_probed = PluginInstallCapabilities::default();
        for format in [
            DisplayFormat::Table,
            DisplayFormat::Card,
            DisplayFormat::Json,
        ] {
            let json = capabilities_to_json(&not_probed, format);
            assert!(json["cuda_libraries"].is_null());
            assert!(json["x86_64_level"].is_null());
        }
    }

    #[test]
    fn disabled_capabilities_show_the_reason_and_no_free_space() {
        let c = PluginInstallCapabilities {
            enabled: false,
            unavailable_reason: Some(PluginInstallUnavailableReason::Scalable as i32),
            target: "aarch64-apple-darwin".to_string(),
            abi: None,
            max_file_bytes: 1024,
            free_bytes: None,
            x86_64_level: None,
            cuda_libraries: None,
        };
        let json = capabilities_to_json(&c, DisplayFormat::Table);
        assert_eq!(json["enabled"], false);
        assert_eq!(json["unavailable_reason"], "SCALABLE");
        assert!(json["abi"].is_null());
        assert!(json["free_bytes"].is_null());
    }

    #[test]
    fn every_installed_state_is_shown_by_name() {
        for (state, name) in [
            (InstalledPluginState::Loaded, "LOADED"),
            (InstalledPluginState::NotLoaded, "NOT_LOADED"),
            (
                InstalledPluginState::LoadedFromOtherPath,
                "LOADED_FROM_OTHER_PATH",
            ),
            (InstalledPluginState::FilesOnly, "FILES_ONLY"),
        ] {
            let json = installed_plugin_to_json(&installed(state), DisplayFormat::Table);
            assert_eq!(json["state"], name);
        }
    }

    #[test]
    fn an_unknown_state_is_shown_by_number() {
        let mut p = installed(InstalledPluginState::Loaded);
        p.state = 99;
        assert_eq!(
            installed_plugin_to_json(&p, DisplayFormat::Table)["state"],
            "99"
        );
    }

    #[test]
    fn an_installed_plugin_shows_its_runner_and_artifact() {
        let mut p = installed(InstalledPluginState::LoadedFromOtherPath);
        p.loaded_path = Some("/opt/plugins/libhello.so".to_string());
        let json = installed_plugin_to_json(&p, DisplayFormat::Table);
        assert_eq!(json["plugin_id"], "hello");
        assert_eq!(json["runner_id"], 9);
        assert_eq!(json["runner_name"], "Hello");
        assert_eq!(json["version"], "1.0.0");
        assert_eq!(json["variant"], "cpu");
        assert_eq!(json["file_name"], "libhello.so");
        assert_eq!(json["size"], 2048);
        assert_eq!(json["sha256"], "ab".repeat(32));
        assert_eq!(json["installed_at"], "2023-11-14 22:13:20 UTC");
        assert_eq!(json["loaded_path"], "/opt/plugins/libhello.so");

        let raw = installed_plugin_to_json(&p, DisplayFormat::Json);
        assert_eq!(raw["installed_at"], 1_700_000_000_000_i64);
    }

    #[test]
    fn files_only_has_no_runner_or_artifact() {
        let p = InstalledPlugin {
            plugin_id: "left".to_string(),
            runner_id: None,
            runner_name: String::new(),
            state: InstalledPluginState::FilesOnly as i32,
            artifact: None,
            loaded_path: None,
        };
        let json = installed_plugin_to_json(&p, DisplayFormat::Table);
        assert_eq!(json["state"], "FILES_ONLY");
        assert!(json["runner_id"].is_null());
        assert!(json["version"].is_null());
        assert!(json["installed_at"].is_null());
        assert!(json["loaded_path"].is_null());
    }

    #[test]
    fn an_install_response_shows_the_update_and_previous_version() {
        let r = InstallPluginResponse {
            installed: Some(installed(InstalledPluginState::Loaded)),
            previous: Some(artifact("0.9.0")),
            updated: true,
        };
        let json = install_response_to_json(&r, DisplayFormat::Card);
        assert_eq!(json["plugin_id"], "hello");
        assert_eq!(json["updated"], true);
        assert_eq!(json["previous_version"], "0.9.0");
        assert_eq!(json["previous_sha256"], "ab".repeat(32));

        let fresh = InstallPluginResponse {
            installed: Some(installed(InstalledPluginState::Loaded)),
            previous: None,
            updated: false,
        };
        let json = install_response_to_json(&fresh, DisplayFormat::Card);
        assert_eq!(json["updated"], false);
        assert!(json["previous_version"].is_null());
    }
}
