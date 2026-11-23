use serde::{Deserialize, Serialize};
use std::path::Path;
use thiserror::Error;

const PRESET_NORMAL: &str = include_str!("../scenarios/normal.toml");
const PRESET_NOISY: &str = include_str!("../scenarios/noisy.toml");
const PRESET_DEGRADED: &str = include_str!("../scenarios/degraded.toml");

#[derive(Debug, Error)]
pub enum ScenarioError {
    #[error("failed to read scenario file '{path}': {source}")]
    Io {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("failed to parse scenario TOML: {0}")]
    Parse(#[from] toml::de::Error),
    #[error("invalid scenario parameter: {0}")]
    Invalid(String),
}

/// Declarative, parameterized profile defining a Factory Simulator's Tag count,
/// sampling cadence, random seed, and Fault rates for repeatable testing.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Scenario {
    pub name: String,
    pub tags: usize,
    pub rate_ms: u64,
    pub seed: u64,
    pub jitter_scale: f64,
    #[serde(alias = "chaos_rate")]
    pub fault_rate: f64,
    pub failure_rate: f64,
    pub spike_rate: f64,
    pub drop_rate: f64,
}

impl Default for Scenario {
    fn default() -> Self {
        Self {
            name: "normal".to_owned(),
            tags: 12,
            rate_ms: 1000,
            seed: 42,
            jitter_scale: 0.5,
            fault_rate: 0.0,
            failure_rate: 0.0,
            spike_rate: 0.005,
            drop_rate: 0.0,
        }
    }
}

/// Optional CLI overrides applied on top of a loaded Scenario.
#[derive(Debug, Clone, Default)]
pub struct ScenarioOverrides {
    pub tags: Option<usize>,
    pub rate_ms: Option<u64>,
    pub seed: Option<u64>,
    pub fault_rate: Option<f64>,
    pub failure_rate: Option<f64>,
    pub spike_rate: Option<f64>,
    pub drop_rate: Option<f64>,
}

impl Scenario {
    /// Load a built-in preset Scenario by name (`normal`, `noisy`, `degraded`).
    pub fn preset(name: &str) -> Option<Self> {
        let raw = match name.trim().to_ascii_lowercase().as_str() {
            "normal" => PRESET_NORMAL,
            "noisy" => PRESET_NOISY,
            "degraded" => PRESET_DEGRADED,
            _ => return None,
        };
        Self::from_toml(raw).ok()
    }

    /// List built-in preset Scenario names.
    pub fn preset_names() -> &'static [&'static str] {
        &["normal", "noisy", "degraded"]
    }

    /// Parse a Scenario from TOML text and validate all parameters.
    pub fn from_toml(content: &str) -> Result<Self, ScenarioError> {
        let scenario: Self = toml::from_str(content)?;
        scenario.validate()?;
        Ok(scenario)
    }

    /// Load a Scenario by preset name (`normal`, `noisy`, `degraded`) or from a TOML file path.
    pub fn load(name_or_path: &str) -> Result<Self, ScenarioError> {
        if let Some(preset) = Self::preset(name_or_path) {
            return Ok(preset);
        }
        let path = Path::new(name_or_path);
        let content = std::fs::read_to_string(path).map_err(|source| ScenarioError::Io {
            path: name_or_path.to_owned(),
            source,
        })?;
        Self::from_toml(&content)
    }

    /// Apply optional CLI overrides and validate the resulting Scenario.
    pub fn with_overrides(mut self, overrides: &ScenarioOverrides) -> Result<Self, ScenarioError> {
        if let Some(tags) = overrides.tags {
            self.tags = tags;
        }
        if let Some(rate_ms) = overrides.rate_ms {
            self.rate_ms = rate_ms;
        }
        if let Some(seed) = overrides.seed {
            self.seed = seed;
        }
        if let Some(fault_rate) = overrides.fault_rate {
            self.fault_rate = fault_rate;
        }
        if let Some(failure_rate) = overrides.failure_rate {
            self.failure_rate = failure_rate;
        }
        if let Some(spike_rate) = overrides.spike_rate {
            self.spike_rate = spike_rate;
        }
        if let Some(drop_rate) = overrides.drop_rate {
            self.drop_rate = drop_rate;
        }
        self.validate()?;
        Ok(self)
    }

    pub fn validate(&self) -> Result<(), ScenarioError> {
        if self.tags == 0 {
            return Err(ScenarioError::Invalid("tags must be >= 1".into()));
        }
        if self.rate_ms == 0 {
            return Err(ScenarioError::Invalid("rate_ms must be >= 1".into()));
        }
        if !self.jitter_scale.is_finite() || self.jitter_scale < 0.0 {
            return Err(ScenarioError::Invalid(
                "jitter_scale must be finite and >= 0.0".into(),
            ));
        }
        for (field, val) in [
            ("fault_rate", self.fault_rate),
            ("failure_rate", self.failure_rate),
            ("spike_rate", self.spike_rate),
            ("drop_rate", self.drop_rate),
        ] {
            if !val.is_finite() || !(0.0..=1.0).contains(&val) {
                return Err(ScenarioError::Invalid(format!(
                    "{field} must be within 0.0..=1.0 (got {val})"
                )));
            }
        }
        Ok(())
    }
}
