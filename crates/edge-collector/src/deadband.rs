//! Per-Tag Deadband and Heartbeat Interval filtering for an Edge Collector.

use std::collections::{HashMap, HashSet};

use chrono::{DateTime, Duration, Utc};
use shared::{QualityCode, Sample, SampleValue, Tag, TagId};

/// Numeric change threshold mode for a Tag's Deadband.
#[derive(Debug, Clone, Copy, PartialEq)]
pub enum DeadbandMode {
    /// Forward when `|new - last| >= threshold`. Values `<= 0.0` disable numeric Deadband.
    Absolute(f64),
    /// Forward when `|new - last| >= |last| * (percent / 100.0)` (or `new != 0.0` when `last == 0.0`).
    /// Values `<= 0.0` disable numeric Deadband.
    Percentage(f64),
}

/// Per-Tag Deadband and Heartbeat Interval configuration.
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct TagFilterConfig {
    pub mode: DeadbandMode,
    pub heartbeat_interval_ms: u64,
}

impl Default for TagFilterConfig {
    fn default() -> Self {
        Self {
            mode: DeadbandMode::Absolute(0.0),
            heartbeat_interval_ms: 0,
        }
    }
}

impl From<&Tag> for TagFilterConfig {
    fn from(tag: &Tag) -> Self {
        Self {
            mode: DeadbandMode::Absolute(tag.deadband),
            heartbeat_interval_ms: tag.heartbeat_interval_ms,
        }
    }
}

#[derive(Debug, Clone)]
struct LastForwarded {
    timestamp: DateTime<Utc>,
    value: SampleValue,
    quality_code: QualityCode,
}

/// Stateful per-Tag Deadband and Heartbeat Interval filter.
#[derive(Debug, Default)]
pub struct DeadbandFilter {
    configs: HashMap<TagId, TagFilterConfig>,
    last_forwarded: HashMap<TagId, LastForwarded>,
}

impl DeadbandFilter {
    pub fn new() -> Self {
        Self::default()
    }

    /// Set or update the filter configuration for a single Tag without discarding its baseline state.
    pub fn set_tag_config(&mut self, tag_id: impl Into<TagId>, config: TagFilterConfig) {
        self.configs.insert(tag_id.into(), config);
    }

    /// Reload Tag configurations from a full Tag snapshot fetched from the Historian Server.
    ///
    /// Preserves last-forwarded baseline state for Tags that remain present and removes state for
    /// Tags that are no longer assigned.
    pub fn update_from_tags(&mut self, tags: &[Tag]) {
        let mut active_ids: HashSet<&str> = HashSet::with_capacity(tags.len());
        for tag in tags {
            active_ids.insert(tag.id.as_str());
            self.configs
                .insert(tag.id.clone(), TagFilterConfig::from(tag));
        }

        self.configs.retain(|id, _| active_ids.contains(id.as_str()));
        self.last_forwarded
            .retain(|id, _| active_ids.contains(id.as_str()));
    }

    /// Evaluate whether `sample` should be forwarded or suppressed by Deadband.
    ///
    /// Forwarding rules:
    /// 1. First Sample for a Tag always forwards.
    /// 2. Any Quality Code transition (`Good` <-> `Uncertain` <-> `Bad`) always forwards immediately.
    /// 3. If Heartbeat Interval (`heartbeat_interval_ms > 0`) has elapsed since the last forwarded
    ///    Sample, always forwards.
    /// 4. Non-numeric (`Boolean`, `String`) Samples forward immediately on value change and
    ///    suppress identical values until Heartbeat Interval.
    /// 5. Numeric (`Float`, `Integer`) Samples forward when the configured Deadband threshold is
    ///    met or exceeded (or when Deadband is `<= 0.0`).
    pub fn should_forward(&mut self, sample: &Sample) -> bool {
        let config = self
            .configs
            .get(&sample.tag_id)
            .copied()
            .unwrap_or_default();

        let forward = match self.last_forwarded.get(&sample.tag_id) {
            None => true,
            Some(last) => {
                if sample.quality_code != last.quality_code {
                    true
                } else if config.heartbeat_interval_ms > 0
                    && (sample.timestamp - last.timestamp)
                        >= Duration::milliseconds(config.heartbeat_interval_ms as i64)
                {
                    true
                } else {
                    value_exceeds_deadband(&last.value, &sample.value, config.mode)
                }
            }
        };

        if forward {
            self.last_forwarded.insert(
                sample.tag_id.clone(),
                LastForwarded {
                    timestamp: sample.timestamp,
                    value: sample.value.clone(),
                    quality_code: sample.quality_code,
                },
            );
        }

        forward
    }
}

fn value_exceeds_deadband(last: &SampleValue, current: &SampleValue, mode: DeadbandMode) -> bool {
    match (last, current) {
        (SampleValue::Float(a), SampleValue::Float(b)) => numeric_exceeds_deadband(*a, *b, mode),
        (SampleValue::Integer(a), SampleValue::Integer(b)) => {
            numeric_exceeds_deadband(*a as f64, *b as f64, mode)
        }
        (SampleValue::Float(a), SampleValue::Integer(b)) => {
            numeric_exceeds_deadband(*a, *b as f64, mode)
        }
        (SampleValue::Integer(a), SampleValue::Float(b)) => {
            numeric_exceeds_deadband(*a as f64, *b, mode)
        }
        // Non-numeric values (Boolean, String, or mismatched types) bypass Deadband on any change.
        _ => last != current,
    }
}

fn numeric_exceeds_deadband(last: f64, current: f64, mode: DeadbandMode) -> bool {
    if last.is_nan() || current.is_nan() {
        return !(last.is_nan() && current.is_nan());
    }

    match mode {
        DeadbandMode::Absolute(threshold) => {
            if threshold <= 0.0 {
                true
            } else {
                (current - last).abs() >= threshold
            }
        }
        DeadbandMode::Percentage(percent) => {
            if percent <= 0.0 {
                true
            } else if last == 0.0 {
                current != 0.0
            } else {
                let threshold = last.abs() * (percent / 100.0);
                (current - last).abs() >= threshold
            }
        }
    }
}
