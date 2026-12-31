use anyhow::Result;
use serde::{Deserialize, Serialize};

use crate::utils::filenamify::filenamify;

/// NFO 文件使用的时间类型
#[derive(Serialize, Deserialize, Default, Clone, Copy)]
#[serde(rename_all = "lowercase")]
pub enum NFOTimeType {
    #[default]
    FavTime,
    PubTime,
}

/// 并发下载相关的配置
#[derive(Serialize, Deserialize, Clone)]
pub struct ConcurrentLimit {
    pub video: usize,
    pub page: usize,
    pub rate_limit: Option<RateLimit>,
}

#[derive(Serialize, Deserialize, Clone)]
pub struct RateLimit {
    pub limit: usize,
    pub duration: u64,
}

impl Default for ConcurrentLimit {
    fn default() -> Self {
        Self {
            video: 3,
            page: 2,
            // 默认的限速配置，每 250ms 允许请求 4 次
            rate_limit: Some(RateLimit {
                limit: 4,
                duration: 250,
            }),
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Default)]
pub struct SkipOption {
    pub no_poster: bool,
    pub no_video_nfo: bool,
    pub no_upper: bool,
    pub no_danmaku: bool,
    pub no_subtitle: bool,
}

#[derive(Serialize, Deserialize, Clone)]
#[serde(untagged)]
pub enum Trigger {
    Interval(u64),
    Cron(String),
}

impl Default for Trigger {
    fn default() -> Self {
        Trigger::Interval(1200)
    }
}

#[derive(Serialize, Deserialize, Clone, Default)]
pub struct DanmakuUpdatePolicy {
    pub enabled: bool,
    pub milestones: Vec<DanmakuUpdateMilestone>,
}

#[derive(Serialize, Deserialize, Clone, Copy)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum DanmakuUpdateMilestone {
    Once { at_days: u32 },
    Periodic { until_days: u32, interval_hours: u32 },
}

impl DanmakuUpdateMilestone {
    pub fn end_days(self) -> i64 {
        i64::from(match self {
            Self::Once { at_days } => at_days,
            Self::Periodic { until_days, .. } => until_days,
        })
    }

    pub fn start_hours(self) -> i64 {
        match self {
            DanmakuUpdateMilestone::Once { at_days } => at_days as i64 * 24,
            DanmakuUpdateMilestone::Periodic {
                until_days,
                interval_hours,
            } => i64::min(until_days as i64 * 24, interval_hours as i64),
        }
    }
}

impl DanmakuUpdatePolicy {
    pub fn validate(&self) -> Result<(), &'static str> {
        if !self.enabled {
            return Ok(());
        }
        let mut previous_end_days = 0;
        for milestone in &self.milestones {
            if milestone.end_days() <= previous_end_days {
                return Err("弹幕更新的里程碑天数必须大于 0 且严格递增");
            }
            if matches!(milestone, DanmakuUpdateMilestone::Periodic { interval_hours: 0, .. }) {
                return Err("弹幕更新的刷新间隔必须大于 0");
            }
            previous_end_days = milestone.end_days();
        }
        Ok(())
    }
}

pub trait PathSafeTemplate {
    fn path_safe_register(&mut self, name: &'static str, template: impl Into<String>) -> Result<()>;
    fn path_safe_render(&self, name: &'static str, data: &serde_json::Value) -> Result<String>;
}

const UNIX_SEP_PLACEHOLDER: &str = "__SEP__";
const WINDOWS_FORWARD_SEP_PLACEHOLDER: &str = "__SEP_FWD__";
const WINDOWS_BACK_SEP_PLACEHOLDER: &str = "__SEP_BACK__";
const WINDOWS_DRIVE_COLON_PLACEHOLDER: &str = "__SEP_DRIVE_COLON__";

/// 在模板渲染前把分隔符替换为占位符, 避免被 filenamify 当成非法字符替换掉.
/// Unix 保持原有行为, 只保护 `/`(反斜杠仍交由 filenamify 处理);
/// Windows 同时保护 `/` 与 `\`, 并保护开头盘符的冒号(其它冒号仍交由 filenamify 处理).
fn mask_template_path(template: &str, windows: bool) -> String {
    if !windows {
        return template.replace('/', UNIX_SEP_PLACEHOLDER);
    }
    let bytes = template.as_bytes();
    let (drive_prefix, rest) = if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        (
            format!("{}{}", bytes[0] as char, WINDOWS_DRIVE_COLON_PLACEHOLDER),
            &template[2..],
        )
    } else {
        (String::new(), template)
    };
    let mut masked = String::with_capacity(template.len() + 16);
    masked.push_str(&drive_prefix);
    for ch in rest.chars() {
        match ch {
            '/' => masked.push_str(WINDOWS_FORWARD_SEP_PLACEHOLDER),
            '\\' => masked.push_str(WINDOWS_BACK_SEP_PLACEHOLDER),
            _ => masked.push(ch),
        }
    }
    masked
}

/// 先对渲染结果执行 filenamify 清理插值变量中的非法字符, 再把模板占位符还原为原始路径字符.
fn unmask_rendered_path(rendered: &str, windows: bool) -> String {
    let safe = filenamify(rendered);
    if !windows {
        return safe.replace(UNIX_SEP_PLACEHOLDER, "/");
    }
    safe.replace(WINDOWS_FORWARD_SEP_PLACEHOLDER, "/")
        .replace(WINDOWS_BACK_SEP_PLACEHOLDER, "\\")
        .replace(WINDOWS_DRIVE_COLON_PLACEHOLDER, ":")
}

/// 每次渲染随机生成的临时 token 映射, 用于避免数据中的固定占位符字面量在还原阶段被误解释为路径字符.
struct PlaceholderEscape {
    mappings: Vec<(&'static str, String)>,
}

impl PlaceholderEscape {
    fn new(data: &serde_json::Value) -> Self {
        let serialized = serde_json::to_string(data).unwrap_or_default();
        let placeholders = [
            UNIX_SEP_PLACEHOLDER,
            WINDOWS_FORWARD_SEP_PLACEHOLDER,
            WINDOWS_BACK_SEP_PLACEHOLDER,
            WINDOWS_DRIVE_COLON_PLACEHOLDER,
        ];
        let mut mappings: Vec<(&'static str, String)> = Vec::with_capacity(placeholders.len());
        for placeholder in placeholders {
            let token = loop {
                let token = format!("__BILI_SAFE_{}__", uuid::Uuid::new_v4().simple());
                if !serialized.contains(&token) && mappings.iter().all(|(_, existing)| existing != &token) {
                    break token;
                }
            };
            mappings.push((placeholder, token));
        }
        Self { mappings }
    }

    fn escape(&self, input: &str) -> String {
        let mut escaped = input.to_string();
        for (placeholder, token) in &self.mappings {
            if escaped.contains(placeholder) {
                escaped = escaped.replace(placeholder, token);
            }
        }
        escaped
    }

    fn restore(&self, input: &str) -> String {
        let mut restored = input.to_string();
        for (placeholder, token) in &self.mappings {
            if restored.contains(token.as_str()) {
                restored = restored.replace(token.as_str(), placeholder);
            }
        }
        restored
    }
}

fn escape_render_data(value: &mut serde_json::Value, escape: &PlaceholderEscape) {
    match value {
        serde_json::Value::String(text) => *text = escape.escape(text),
        serde_json::Value::Array(items) => {
            for item in items {
                escape_render_data(item, escape);
            }
        }
        serde_json::Value::Object(map) => {
            let entries = std::mem::take(map);
            for (key, mut value) in entries {
                let key = escape.escape(&key);
                escape_render_data(&mut value, escape);
                map.insert(key, value);
            }
        }
        _ => {}
    }
}

fn render_path_safe_with_platform(
    renderer: impl FnOnce(&serde_json::Value) -> Result<String>,
    data: &serde_json::Value,
    windows: bool,
) -> Result<String> {
    let escape = PlaceholderEscape::new(data);
    let mut escaped_data = data.clone();
    escape_render_data(&mut escaped_data, &escape);
    let rendered = renderer(&escaped_data)?;
    let unmasked = unmask_rendered_path(&rendered, windows);
    Ok(escape.restore(&unmasked))
}

/// 通过将模板字符串中的分隔符替换为自定义的字符串，使得模板字符串中的分隔符得以保留
impl PathSafeTemplate for handlebars::Handlebars<'_> {
    fn path_safe_register(&mut self, name: &'static str, template: impl Into<String>) -> Result<()> {
        let template = template.into();
        Ok(self.register_template_string(name, mask_template_path(&template, cfg!(windows)))?)
    }

    fn path_safe_render(&self, name: &'static str, data: &serde_json::Value) -> Result<String> {
        render_path_safe_with_platform(|data| Ok(self.render(name, data)?), data, cfg!(windows))
    }
}

#[cfg(test)]
mod tests {
    use std::path::Path;

    use super::*;

    fn render_template_with_platform(template: &str, data: &serde_json::Value, windows: bool) -> String {
        let mut handlebars = handlebars::Handlebars::new();
        // 与原有测试辅助函数保持一致: 不进行 HTML 转义, 便于直接断言 filenamify 结果
        handlebars.register_escape_fn(|data| data.to_string());
        handlebars
            .register_template_string("test", mask_template_path(template, windows))
            .unwrap();
        render_path_safe_with_platform(|data| Ok(handlebars.render("test", data)?), data, windows).unwrap()
    }

    fn render_with_platform(template: &str, value: &str, windows: bool) -> String {
        render_template_with_platform(template, &serde_json::json!({ "name": value }), windows)
    }

    #[test]
    fn windows_template_preserves_paths_and_filenamifies_variables() {
        // 盘符反斜杠模板: 盘符冒号与反斜杠保留, 插值变量中的非法字符被替换
        assert_eq!(
            render_with_platform(r"D:\漫画\{{name}}", r"第1话: 标题/测试\x", true),
            r"D:\漫画\第1话_ 标题_测试_x"
        );
        // 盘符正斜杠模板
        assert_eq!(
            render_with_platform("D:/漫画/{{name}}", "标题<>", true),
            "D:/漫画/标题_"
        );
        // UNC 共享路径
        assert_eq!(
            render_with_platform(r"\\server\share\{{name}}", "测试", true),
            r"\\server\share\测试"
        );
        // 仅保护开头盘符冒号, 其它位置的冒号仍被 filenamify 替换
        assert_eq!(render_with_platform(r"D:\a:b\{{name}}", "x", true), r"D:\a_b\x");
    }

    #[test]
    fn unix_template_keeps_existing_separator_behavior() {
        assert_eq!(
            render_with_platform("{{name}}/sub", "关注/永雏塔菲喵", false),
            "关注_永雏塔菲喵/sub"
        );
        // Unix 下反斜杠不作为路径分隔符, 仍被 filenamify 替换为下划线
        assert_eq!(render_with_platform(r"a\b/{{name}}", "x", false), "a_b/x");
    }

    #[test]
    fn data_placeholders_are_not_interpreted_as_path_characters() {
        // Unix: 数据中的 __SEP__ 保持字面文本, 只有模板自身分隔符变成 `/`
        assert_eq!(
            render_template_with_platform(
                "{{name}}/sub",
                &serde_json::json!({ "name": "__SEP__tmp__SEP__evil" }),
                false
            ),
            "__SEP__tmp__SEP__evil/sub"
        );
        // Windows: 数据中的三种固定占位符均保持字面文本, 不会被还原为 / \ :
        assert_eq!(
            render_template_with_platform(
                r"D:\漫画\{{name}}",
                &serde_json::json!({
                    "name": "__SEP_FWD__a__SEP_BACK__b__SEP_DRIVE_COLON__c"
                }),
                true
            ),
            r"D:\漫画\__SEP_FWD__a__SEP_BACK__b__SEP_DRIVE_COLON__c"
        );
        // 嵌套对象与数组中的字符串同样转义
        assert_eq!(
            render_template_with_platform(
                "{{outer.list.[0]}}/{{outer.text}}",
                &serde_json::json!({
                    "outer": {
                        "list": ["__SEP__x"],
                        "text": "__SEP_FWD__y"
                    }
                }),
                false
            ),
            "__SEP__x/__SEP_FWD__y"
        );
    }

    #[test]
    fn path_safe_render_keeps_placeholder_text_in_data() {
        let mut handlebars = handlebars::Handlebars::new();
        handlebars
            .path_safe_register("test", "{{name}}/{{nested.value}}")
            .unwrap();
        let rendered = handlebars
            .path_safe_render(
                "test",
                &serde_json::json!({
                    "name": "__SEP__tmp__SEP__evil",
                    "nested": { "value": "__SEP_DRIVE_COLON__" }
                }),
            )
            .unwrap();
        assert_eq!(rendered, "__SEP__tmp__SEP__evil/__SEP_DRIVE_COLON__");
        assert!(!Path::new(&rendered).is_absolute());
        assert_eq!(
            Path::new("/base").join(&rendered),
            Path::new("/base/__SEP__tmp__SEP__evil/__SEP_DRIVE_COLON__")
        );
    }
}
