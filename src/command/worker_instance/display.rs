use crate::display::DisplayFormat;
use crate::jobworkerp::data::WorkerInstance;
use crate::jobworkerp::service::InstanceChannelInfo;
use chrono::{DateTime, Utc};
use serde_json::Value as JsonValue;

fn format_timestamp(millis: i64, format: DisplayFormat) -> JsonValue {
    match format {
        DisplayFormat::Json => serde_json::json!(millis),
        _ => DateTime::<Utc>::from_timestamp_millis(millis).map_or_else(
            || serde_json::json!(millis),
            |dt| serde_json::json!(dt.format("%Y-%m-%d %H:%M:%S UTC").to_string()),
        ),
    }
}

#[must_use]
pub fn worker_instance_to_json(instance: &WorkerInstance, format: &DisplayFormat) -> JsonValue {
    let id = instance.id.as_ref().map(|id| id.value);
    let data = instance.data.as_ref();
    let channels: Vec<JsonValue> = data.map_or_else(Vec::new, |data| {
        data.channels
            .iter()
            .map(|ch| {
                serde_json::json!({
                    "name": if ch.name.is_empty() { "[default]".to_string() } else { ch.name.clone() },
                    "concurrency": ch.concurrency,
                })
            })
            .collect()
    });
    let host_status = data.and_then(|d| d.host_status.as_ref()).map(|status| {
        let mut json = serde_json::json!(status);
        json["updated_at"] = format_timestamp(status.updated_at, *format);
        json
    });

    serde_json::json!({
        "id": id,
        "ip_address": data.map(|d| &d.ip_address),
        "hostname": data.and_then(|d| d.hostname.as_ref()),
        "channels": channels,
        "registered_at": data.map(|d| format_timestamp(d.registered_at, *format)),
        "last_heartbeat": data.map(|d| format_timestamp(d.last_heartbeat, *format)),
        // Absent from servers older than jobworkerp 0.26.0.
        "host_info": data.and_then(|d| d.host_info.as_ref()),
        "host_status": host_status,
    })
}

#[must_use]
pub fn instance_channel_info_to_json(
    info: &InstanceChannelInfo,
    format: &DisplayFormat,
) -> JsonValue {
    let _ = format;
    serde_json::json!({
        "name": info.name,
        "total_concurrency": info.total_concurrency,
        "active_instances": info.active_instances,
        "worker_count": info.worker_count,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::jobworkerp::data::{HostInfo, HostStatus, WorkerInstanceData, WorkerInstanceId};

    fn instance(host_info: Option<HostInfo>, host_status: Option<HostStatus>) -> WorkerInstance {
        WorkerInstance {
            id: Some(WorkerInstanceId { value: 7 }),
            data: Some(WorkerInstanceData {
                ip_address: "192.168.1.10".to_string(),
                registered_at: 0,
                last_heartbeat: 0,
                host_info,
                host_status,
                ..Default::default()
            }),
        }
    }

    #[test]
    fn the_host_info_and_status_are_shown() {
        let json = worker_instance_to_json(
            &instance(
                Some(HostInfo {
                    os_name: "Ubuntu".to_string(),
                    cpu_cores: 16,
                    labels: [("role".to_string(), "gpu".to_string())].into(),
                    ..Default::default()
                }),
                Some(HostStatus {
                    running_jobs: 2,
                    updated_at: 1_700_000_000_000,
                    ..Default::default()
                }),
            ),
            &DisplayFormat::Table,
        );
        assert_eq!(json["host_info"]["os_name"], "Ubuntu");
        assert_eq!(json["host_info"]["cpu_cores"], 16);
        assert_eq!(json["host_info"]["labels"]["role"], "gpu");
        assert_eq!(json["host_status"]["running_jobs"], 2);
        assert_eq!(json["host_status"]["updated_at"], "2023-11-14 22:13:20 UTC");

        let raw = worker_instance_to_json(
            &instance(
                None,
                Some(HostStatus {
                    updated_at: 1_700_000_000_000,
                    ..Default::default()
                }),
            ),
            &DisplayFormat::Json,
        );
        assert_eq!(raw["host_status"]["updated_at"], 1_700_000_000_000_i64);
    }

    #[test]
    fn an_instance_from_an_older_server_shows_no_host_details() {
        let json = worker_instance_to_json(&instance(None, None), &DisplayFormat::Json);
        assert!(json["host_info"].is_null());
        assert!(json["host_status"].is_null());
    }
}
