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

/// 通过将模板字符串中的分隔符替换为自定义的字符串，使得模板字符串中的分隔符得以保留
impl PathSafeTemplate for handlebars::Handlebars<'_> {
    fn path_safe_register(&mut self, name: &'static str, template: impl Into<String>) -> Result<()> {
        let template = template.into();
        Ok(self.register_template_string(name, mask_template_path(&template, cfg!(windows)))?)
    }

    fn path_safe_render(&self, name: &'static str, data: &serde_json::Value) -> Result<String> {
        Ok(unmask_rendered_path(&self.render(name, data)?, cfg!(windows)))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn render_with_platform(template: &str, value: &str, windows: bool) -> String {
        let masked = mask_template_path(template, windows);
        let rendered = masked.replace("{{name}}", value);
        unmask_rendered_path(&rendered, windows)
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
}
