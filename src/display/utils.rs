//! Utility functions for display formatting
//!
//! This module provides helper functions for string manipulation,
//! JSON hierarchy formatting, and other display-related utilities.

use std::ffi::OsStr;
use std::fmt::Write;
use std::io::IsTerminal;

use serde_json::Value as JsonValue;

/// Truncate a string to specified length with ellipsis
#[must_use]
pub fn truncate_string(text: &str, max_length: Option<usize>) -> String {
    match max_length {
        Some(max_len) if text.len() > max_len => {
            if max_len <= 3 {
                "...".to_string()
            } else {
                // Find the valid UTF-8 character boundary
                let mut boundary = max_len.saturating_sub(3);
                while !text.is_char_boundary(boundary) && boundary > 0 {
                    boundary -= 1;
                }
                format!("{}...", &text[..boundary])
            }
        }
        _ => text.to_string(),
    }
}

/// Format JSON value for hierarchical display with indentation
#[must_use]
pub fn format_json_hierarchy(
    value: &JsonValue,
    indent_level: usize,
    max_field_length: Option<usize>,
) -> String {
    let indent = "  ".repeat(indent_level);

    let child_indent = indent_level + 1;

    match value {
        JsonValue::Null => "null".to_string(),
        JsonValue::Bool(b) => b.to_string(),
        JsonValue::Number(n) => n.to_string(),
        JsonValue::String(s) => {
            format!("\"{}\"", truncate_string(s, max_field_length))
        }
        JsonValue::Array(arr) => {
            if arr.is_empty() {
                return "[]".to_string();
            }

            let mut result = "[\n".to_string();
            for (i, item) in arr.iter().enumerate() {
                let formatted_item = format_json_hierarchy(item, child_indent, max_field_length);
                let _ = write!(result, "{indent}  {formatted_item}");
                if i < arr.len() - 1 {
                    result.push(',');
                }
                result.push('\n');
            }
            let _ = write!(result, "{indent}]");
            result
        }
        JsonValue::Object(obj) => {
            if obj.is_empty() {
                return "{}".to_string();
            }

            let mut result = "{\n".to_string();
            let entries: Vec<_> = obj.iter().collect();
            for (i, (key, value)) in entries.iter().enumerate() {
                let formatted_value = format_json_hierarchy(value, child_indent, max_field_length);
                let _ = write!(result, "{indent}  \"{key}\": {formatted_value}");
                if i < entries.len() - 1 {
                    result.push(',');
                }
                result.push('\n');
            }
            let _ = write!(result, "{indent}}}");
            result
        }
    }
}

/// Convert `JsonValue` to a flat key-value representation for table display
#[must_use]
pub fn flatten_json_for_table(value: &JsonValue, prefix: &str) -> Vec<(String, String)> {
    let mut result = Vec::new();

    match value {
        JsonValue::Object(obj) => {
            for (key, val) in obj {
                let full_key = if prefix.is_empty() {
                    key.clone()
                } else {
                    format!("{prefix}.{key}")
                };

                match val {
                    JsonValue::Object(_) | JsonValue::Array(_) => {
                        result.extend(flatten_json_for_table(val, &full_key));
                    }
                    _ => {
                        result.push((full_key, json_value_to_string(val)));
                    }
                }
            }
        }
        JsonValue::Array(arr) => {
            for (i, item) in arr.iter().enumerate() {
                let indexed_key = format!("{prefix}[{i}]");
                match item {
                    JsonValue::Object(_) | JsonValue::Array(_) => {
                        result.extend(flatten_json_for_table(item, &indexed_key));
                    }
                    _ => {
                        result.push((indexed_key, json_value_to_string(item)));
                    }
                }
            }
        }
        _ => {
            result.push((prefix.to_string(), json_value_to_string(value)));
        }
    }

    result
}

/// Convert `JsonValue` to display string
#[must_use]
pub fn json_value_to_string(value: &JsonValue) -> String {
    match value {
        JsonValue::Null => "null".to_string(),
        JsonValue::Bool(b) => b.to_string(),
        JsonValue::Number(n) => n.to_string(),
        JsonValue::String(s) => s.clone(),
        JsonValue::Array(_) | JsonValue::Object(_) => {
            // For complex nested structures, show compact JSON
            serde_json::to_string(value).unwrap_or_else(|_| "Invalid JSON".to_string())
        }
    }
}

/// Check if terminal output supports colors
#[must_use]
pub fn supports_color() -> bool {
    color_enabled(
        std::io::stdout().is_terminal(),
        std::env::var_os("NO_COLOR").as_deref(),
        std::env::var("TERM").ok().as_deref(),
    )
}

/// Colors only for a terminal, unless `NO_COLOR` is set (to any value) or the
/// terminal is `dumb`; an unset `TERM` (as on Windows) allows them.
fn color_enabled(is_tty: bool, no_color: Option<&OsStr>, term: Option<&str>) -> bool {
    is_tty && no_color.is_none() && term != Some("dumb")
}

/// Timestamp in milliseconds as a JSON value: raw for JSON output, so that it
/// stays machine-readable, and as a UTC date time otherwise.
#[must_use]
pub fn format_timestamp(millis: i64, format: crate::display::DisplayFormat) -> JsonValue {
    if format == crate::display::DisplayFormat::Json {
        serde_json::json!(millis)
    } else {
        chrono::DateTime::<chrono::Utc>::from_timestamp_millis(millis).map_or_else(
            || serde_json::json!(millis),
            |dt| serde_json::json!(dt.format("%Y-%m-%d %H:%M:%S UTC").to_string()),
        )
    }
}

/// Enum value as its proto name without the type prefix, or its number when
/// this client does not know it.
#[must_use]
pub fn proto_enum_name(name: Option<&str>, prefix: &str, value: i32) -> String {
    name.map_or_else(
        || value.to_string(),
        |n| n.strip_prefix(prefix).unwrap_or(n).to_string(),
    )
}

#[cfg(test)]
mod tests {
    #[test]
    fn proto_enum_name_strips_the_prefix_or_shows_the_number() {
        assert_eq!(
            super::proto_enum_name(Some("STATE_LOADED"), "STATE_", 1),
            "LOADED"
        );
        assert_eq!(super::proto_enum_name(Some("OTHER"), "STATE_", 1), "OTHER");
        assert_eq!(super::proto_enum_name(None, "STATE_", 99), "99");
    }

    #[test]
    fn test_format_timestamp() {
        use crate::display::DisplayFormat;
        let millis = 1_703_001_600_000_i64; // 2023-12-19 16:00:00 UTC
        assert_eq!(
            super::format_timestamp(millis, DisplayFormat::Json),
            serde_json::json!(millis)
        );
        assert_eq!(
            super::format_timestamp(millis, DisplayFormat::Table),
            serde_json::json!("2023-12-19 16:00:00 UTC")
        );
    }

    use super::*;
    use serde_json::json;

    #[test]
    fn color_is_enabled_only_on_a_capable_terminal() {
        let tty = true;
        let not_tty = false;
        let no_color = Some(OsStr::new("1"));
        let xterm = Some("xterm-256color");

        assert!(color_enabled(tty, None, None));
        assert!(color_enabled(tty, None, xterm));
        assert!(!color_enabled(not_tty, None, xterm));
        assert!(!color_enabled(tty, no_color, xterm));
        // NO_COLOR disables colors whatever its value, even empty.
        assert!(!color_enabled(tty, Some(OsStr::new("")), xterm));
        assert!(!color_enabled(tty, None, Some("dumb")));
    }

    #[test]
    fn test_truncate_string() {
        assert_eq!(truncate_string("hello", Some(10)), "hello");
        assert_eq!(truncate_string("hello world", Some(8)), "hello...");
        assert_eq!(truncate_string("hi", Some(2)), "hi");
        assert_eq!(truncate_string("hello", Some(2)), "...");
        assert_eq!(truncate_string("hello", None), "hello");

        // Test with Japanese/multibyte characters
        assert_eq!(truncate_string("日本語テスト", Some(20)), "日本語テスト");
        let truncated = truncate_string("文書片埋め込みベクトル検索プラグイン", Some(50));
        assert!(truncated.ends_with("..."));
        assert!(truncated.len() <= 50);

        // Ensure it doesn't panic on character boundaries
        let result = truncate_string("文書片埋め込みベクトル検索プラグイン", Some(47));
        assert!(result.ends_with("..."));
    }

    #[test]
    fn test_json_value_to_string() {
        assert_eq!(json_value_to_string(&json!(null)), "null");
        assert_eq!(json_value_to_string(&json!(true)), "true");
        assert_eq!(json_value_to_string(&json!(42)), "42");
        assert_eq!(json_value_to_string(&json!("test")), "test");
    }

    #[test]
    fn test_flatten_json_for_table() {
        let json_obj = json!({
            "name": "test",
            "nested": {
                "value": 42,
                "array": [1, 2, 3]
            }
        });

        let flattened = flatten_json_for_table(&json_obj, "");
        assert_eq!(flattened.len(), 5);

        // Check if all expected keys are present
        let keys: Vec<String> = flattened.iter().map(|(k, _)| k.clone()).collect();
        assert!(keys.contains(&"name".to_string()));
        assert!(keys.contains(&"nested.value".to_string()));
        assert!(keys.contains(&"nested.array[0]".to_string()));
    }

    #[test]
    fn test_format_json_hierarchy_simple() {
        let json_obj = json!({
            "key": "value",
            "number": 42
        });

        let formatted = format_json_hierarchy(&json_obj, 0, Some(50));
        assert!(formatted.contains("\"key\": \"value\""));
        assert!(formatted.contains("\"number\": 42"));
        assert!(formatted.starts_with('{'));
        assert!(formatted.ends_with('}'));
    }

    #[test]
    fn test_format_json_hierarchy_nested() {
        let json_obj = json!({
            "parent": {
                "child": "value"
            }
        });

        let formatted = format_json_hierarchy(&json_obj, 0, Some(50));
        assert!(formatted.contains("\"parent\":"));
        assert!(formatted.contains("\"child\": \"value\""));
    }
}
