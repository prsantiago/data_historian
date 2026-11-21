use crate::commands::{FaultKind, FaultTarget, SimCommand};
use crate::scenario::Scenario;
use chrono::{DateTime, Utc};
use opcua::types::StatusCode;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use shared::{DataType, InterpolationMode, QualityCode, Sample, SampleValue, Tag};
use std::collections::HashMap;
use std::f64::consts::TAU;

/// Default OPC UA namespace index assigned to the Factory Simulator's custom namespace.
pub const DEFAULT_NAMESPACE_INDEX: u16 = 2;

/// Physics waveform profile for a simulated Tag.
#[derive(Debug, Clone)]
pub enum SignalProfile {
    /// Smooth continuous analog measurement (temperature, tank level) with sensor jitter.
    SmoothAnalog {
        base: f64,
        amplitude: f64,
        period_ticks: f64,
        phase: f64,
        jitter: f64,
        spike_magnitude: f64,
    },
    /// Fast analog measurement (pressure, vibration) prone to sharp spikes.
    FastAnalog {
        base: f64,
        amplitude: f64,
        period_ticks: f64,
        phase: f64,
        jitter: f64,
        spike_magnitude: f64,
    },
    /// Analog flow coupled to a boolean pump Tag in the same unit.
    CoupledFlow {
        nominal_on: f64,
        jitter: f64,
        spike_magnitude: f64,
        pump_period_ticks: u64,
        pump_phase_ticks: u64,
    },
    /// Integer speed measurement (RPM).
    IntegerSpeed {
        base: i64,
        amplitude: i64,
        period_ticks: f64,
        phase: f64,
        jitter: i64,
    },
    /// Monotonically incrementing integer cycle counter.
    IntegerCounter {
        pump_period_ticks: u64,
        pump_phase_ticks: u64,
    },
    /// Discrete boolean on/off equipment state.
    DiscreteBool {
        period_ticks: u64,
        phase_ticks: u64,
        duty_percent: u64,
    },
    /// Discrete string machine operating state (`IDLE`, `RUNNING`, `FAULT`).
    MachineState {
        cycle_ticks: u64,
        phase_ticks: u64,
    },
}

/// Metadata and simulation profile for one simulated Tag.
#[derive(Debug, Clone)]
pub struct SimulatedTag {
    pub tag: Tag,
    pub profile: SignalProfile,
}

#[derive(Debug, Clone)]
struct TagRuntimeState {
    last_value: SampleValue,
    counter: i64,
    prev_pump_on: bool,
    active_fault: Option<FaultKind>,
}

/// Deterministic virtual plant physics and Fault engine.
pub struct PlantEngine {
    scenario: Scenario,
    tags: Vec<SimulatedTag>,
    states: Vec<TagRuntimeState>,
    index_by_id: HashMap<String, usize>,
    rng: ChaCha8Rng,
    tick: u64,
}

impl PlantEngine {
    pub fn new(scenario: Scenario) -> Self {
        let tags = build_plant_catalog(scenario.tags);
        let mut index_by_id = HashMap::with_capacity(tags.len());
        let mut states = Vec::with_capacity(tags.len());

        for (idx, sim_tag) in tags.iter().enumerate() {
            index_by_id.insert(sim_tag.tag.id.clone(), idx);
            let initial_value = match sim_tag.tag.data_type {
                DataType::Float => SampleValue::Float(0.0),
                DataType::Integer => SampleValue::Integer(0),
                DataType::Boolean => SampleValue::Boolean(false),
                DataType::String => SampleValue::String("IDLE".to_owned()),
            };
            states.push(TagRuntimeState {
                last_value: initial_value,
                counter: 0,
                prev_pump_on: false,
                active_fault: None,
            });
        }

        let rng = ChaCha8Rng::seed_from_u64(scenario.seed);
        Self {
            scenario,
            tags,
            states,
            index_by_id,
            rng,
            tick: 0,
        }
    }

    pub fn tags(&self) -> &[SimulatedTag] {
        &self.tags
    }

    pub fn scenario(&self) -> &Scenario {
        &self.scenario
    }

    pub fn tick_count(&self) -> u64 {
        self.tick
    }

    /// Return a summary of active targeted Faults (`(tag_id, FaultKind)`).
    pub fn active_faults(&self) -> Vec<(String, FaultKind)> {
        self.tags
            .iter()
            .zip(self.states.iter())
            .filter_map(|(t, s)| s.active_fault.clone().map(|f| (t.tag.id.clone(), f)))
            .collect()
    }

    /// Advance the virtual plant by one tick and produce one `Sample` per Tag.
    pub fn step(&mut self, timestamp: DateTime<Utc>) -> Vec<Sample> {
        let tick = self.tick;
        self.tick = self.tick.wrapping_add(1);

        let jitter_scale = self.scenario.jitter_scale;
        let failure_rate = self.scenario.failure_rate;
        let spike_rate = self.scenario.spike_rate;
        let chaos_rate = self.scenario.chaos_rate;
        let drop_rate = self.scenario.drop_rate;

        let mut samples = Vec::with_capacity(self.tags.len());

        for idx in 0..self.tags.len() {
            let sim_tag = &self.tags[idx];
            let active_fault = self.states[idx].active_fault.clone();

            // 1. Compute base physics value (unless frozen by a Freeze Fault)
            let mut value = if matches!(active_fault, Some(FaultKind::Freeze)) && tick > 0 {
                self.states[idx].last_value.clone()
            } else {
                compute_physics_value(
                    &sim_tag.profile,
                    tick,
                    jitter_scale,
                    &mut self.states[idx],
                    &mut self.rng,
                )
            };

            // 2. Determine Quality Code and stochastic Faults
            let mut quality = QualityCode::Good;
            let mut raw_status = StatusCode::Good.bits();

            let eff_failure = (failure_rate + chaos_rate * 0.5).clamp(0.0, 1.0);
            let eff_spike = (spike_rate + chaos_rate * 0.5).clamp(0.0, 1.0);

            // Stochastic communication drop -> BadCommunicationError
            if drop_rate > 0.0 && self.rng.gen_bool(drop_rate) {
                quality = QualityCode::Bad;
                raw_status = StatusCode::BadCommunicationError.bits();
            } else if eff_failure > 0.0 && self.rng.gen_bool(eff_failure) {
                if self.rng.gen_bool(0.7) {
                    quality = QualityCode::Bad;
                    raw_status = StatusCode::BadSensorFailure.bits();
                } else {
                    quality = QualityCode::Uncertain;
                    raw_status = StatusCode::UncertainLastUsableValue.bits();
                }
            }

            // Stochastic spike on analog Tags
            if quality == QualityCode::Good && eff_spike > 0.0 && self.rng.gen_bool(eff_spike) {
                apply_spike(&mut value, &sim_tag.profile, None, &mut self.rng);
            }

            // 3. Apply targeted interactive Fault override (takes precedence)
            if let Some(fault) = active_fault {
                match fault {
                    FaultKind::Bad => {
                        quality = QualityCode::Bad;
                        raw_status = StatusCode::BadSensorFailure.bits();
                    }
                    FaultKind::Uncertain => {
                        quality = QualityCode::Uncertain;
                        raw_status = StatusCode::UncertainLastUsableValue.bits();
                    }
                    FaultKind::Spike(magnitude) => {
                        apply_spike(&mut value, &sim_tag.profile, magnitude, &mut self.rng);
                    }
                    FaultKind::Freeze => {
                        // Already held value above
                    }
                }
            }

            self.states[idx].last_value = value.clone();
            samples.push(Sample {
                tag_id: sim_tag.tag.id.clone(),
                timestamp,
                value,
                quality_code: quality,
                raw_status_code: Some(raw_status),
            });
        }

        samples
    }

    /// Apply a live interactive command to the plant engine.
    pub fn apply_command(&mut self, cmd: &SimCommand) -> Result<String, String> {
        match cmd {
            SimCommand::SetFailureRate(v) => {
                self.scenario.failure_rate = *v;
                Ok(format!("failure_rate set to {v}"))
            }
            SimCommand::SetSpikeRate(v) => {
                self.scenario.spike_rate = *v;
                Ok(format!("spike_rate set to {v}"))
            }
            SimCommand::SetChaosRate(v) => {
                self.scenario.chaos_rate = *v;
                Ok(format!("chaos_rate set to {v}"))
            }
            SimCommand::SetDropRate(v) => {
                self.scenario.drop_rate = *v;
                Ok(format!("drop_rate set to {v}"))
            }
            SimCommand::SetRateMs(ms) => {
                self.scenario.rate_ms = *ms;
                Ok(format!("rate_ms set to {ms}"))
            }
            SimCommand::InjectFault { target, fault } => {
                let indices = self.resolve_target(target)?;
                for idx in &indices {
                    self.states[*idx].active_fault = Some(fault.clone());
                }
                Ok(format!(
                    "injected {fault:?} fault on {} tag(s)",
                    indices.len()
                ))
            }
            SimCommand::ClearFault { target } => {
                let indices = self.resolve_target(target)?;
                for idx in &indices {
                    self.states[*idx].active_fault = None;
                }
                Ok(format!("cleared faults on {} tag(s)", indices.len()))
            }
            SimCommand::Status => {
                let faults = self.active_faults();
                Ok(format!(
                    "scenario={} tags={} rate_ms={} seed={} failure_rate={} spike_rate={} chaos_rate={} drop_rate={} tick={} active_faults={}",
                    self.scenario.name,
                    self.tags.len(),
                    self.scenario.rate_ms,
                    self.scenario.seed,
                    self.scenario.failure_rate,
                    self.scenario.spike_rate,
                    self.scenario.chaos_rate,
                    self.scenario.drop_rate,
                    self.tick,
                    faults.len(),
                ))
            }
            SimCommand::List => {
                let mut lines = Vec::with_capacity(self.tags.len());
                for (sim_tag, state) in self.tags.iter().zip(self.states.iter()) {
                    let fault_str = match &state.active_fault {
                        Some(f) => format!(" [FAULT: {f:?}]"),
                        None => String::new(),
                    };
                    lines.push(format!(
                        "  {} ({:?}, {}){}",
                        sim_tag.tag.id,
                        sim_tag.tag.data_type,
                        sim_tag.tag.source_address,
                        fault_str
                    ));
                }
                Ok(lines.join("\n"))
            }
            SimCommand::Help => Ok(SimCommand::help_text().to_owned()),
            SimCommand::Disconnect { .. } | SimCommand::Reconnect | SimCommand::Quit => {
                Ok("handled by server supervisor".to_owned())
            }
        }
    }

    fn resolve_target(&self, target: &FaultTarget) -> Result<Vec<usize>, String> {
        match target {
            FaultTarget::All => Ok((0..self.tags.len()).collect()),
            FaultTarget::Tag(id) => {
                if let Some(&idx) = self.index_by_id.get(id) {
                    return Ok(vec![idx]);
                }
                // Also allow matching by OPC UA source_address (e.g. ns=2;s=...)
                if let Some((idx, _)) = self
                    .tags
                    .iter()
                    .enumerate()
                    .find(|(_, t)| t.tag.source_address == *id)
                {
                    return Ok(vec![idx]);
                }
                Err(format!("unknown Tag '{id}' (use 'list' to see Tag IDs)"))
            }
        }
    }
}

fn is_pump_on(tick: u64, period: u64, phase: u64, duty_percent: u64) -> bool {
    let pos = (tick + phase) % period.max(1);
    pos * 100 < period.max(1) * duty_percent
}

fn compute_physics_value(
    profile: &SignalProfile,
    tick: u64,
    jitter_scale: f64,
    state: &mut TagRuntimeState,
    rng: &mut ChaCha8Rng,
) -> SampleValue {
    match profile {
        SignalProfile::SmoothAnalog {
            base,
            amplitude,
            period_ticks,
            phase,
            jitter,
            ..
        } => {
            let wave = (TAU * (tick as f64) / period_ticks + phase).sin();
            let noise = rng.gen_range(-1.0..=1.0) * jitter * jitter_scale;
            SampleValue::Float(base + amplitude * wave + noise)
        }
        SignalProfile::FastAnalog {
            base,
            amplitude,
            period_ticks,
            phase,
            jitter,
            ..
        } => {
            let primary = (TAU * (tick as f64) / period_ticks + phase).sin();
            let harmonic = 0.35 * (TAU * (tick as f64) / (period_ticks * 0.31) + phase).cos();
            let noise = rng.gen_range(-1.0..=1.0) * jitter * jitter_scale;
            SampleValue::Float((base + amplitude * (primary + harmonic) + noise).max(0.0))
        }
        SignalProfile::CoupledFlow {
            nominal_on,
            jitter,
            pump_period_ticks,
            pump_phase_ticks,
            ..
        } => {
            let on = is_pump_on(tick, *pump_period_ticks, *pump_phase_ticks, 70);
            let noise = rng.gen_range(-1.0..=1.0) * jitter * jitter_scale;
            let val = if on {
                (nominal_on + noise).max(0.0)
            } else {
                (noise.abs() * 0.2).max(0.0)
            };
            SampleValue::Float(val)
        }
        SignalProfile::IntegerSpeed {
            base,
            amplitude,
            period_ticks,
            phase,
            jitter,
        } => {
            let wave = (TAU * (tick as f64) / period_ticks + phase).sin();
            let j = ((*jitter as f64) * jitter_scale).round() as i64;
            let noise = if j > 0 { rng.gen_range(-j..=j) } else { 0 };
            let val = (*base as f64 + (*amplitude as f64) * wave).round() as i64 + noise;
            SampleValue::Integer(val.max(0))
        }
        SignalProfile::IntegerCounter {
            pump_period_ticks,
            pump_phase_ticks,
        } => {
            let on = is_pump_on(tick, *pump_period_ticks, *pump_phase_ticks, 70);
            if on && !state.prev_pump_on {
                state.counter += 1;
            }
            state.prev_pump_on = on;
            SampleValue::Integer(state.counter)
        }
        SignalProfile::DiscreteBool {
            period_ticks,
            phase_ticks,
            duty_percent,
        } => SampleValue::Boolean(is_pump_on(tick, *period_ticks, *phase_ticks, *duty_percent)),
        SignalProfile::MachineState {
            cycle_ticks,
            phase_ticks,
        } => {
            let cycle = (*cycle_ticks).max(1);
            let pos = (tick + *phase_ticks) % cycle;
            let ratio = (pos * 100) / cycle;
            let label = if ratio < 15 {
                "IDLE"
            } else if ratio < 92 {
                "RUNNING"
            } else {
                "FAULT"
            };
            SampleValue::String(label.to_owned())
        }
    }
}

fn apply_spike(
    value: &mut SampleValue,
    profile: &SignalProfile,
    explicit_magnitude: Option<f64>,
    rng: &mut ChaCha8Rng,
) {
    let default_mag = match profile {
        SignalProfile::SmoothAnalog {
            spike_magnitude, ..
        }
        | SignalProfile::FastAnalog {
            spike_magnitude, ..
        }
        | SignalProfile::CoupledFlow {
            spike_magnitude, ..
        } => *spike_magnitude,
        SignalProfile::IntegerSpeed { amplitude, .. } => (*amplitude * 5) as f64,
        _ => 100.0,
    };

    let mag = explicit_magnitude.unwrap_or_else(|| default_mag * rng.gen_range(0.8..=1.4));

    match value {
        SampleValue::Float(v) => *v += mag,
        SampleValue::Integer(v) => *v += mag.round() as i64,
        SampleValue::Boolean(_) | SampleValue::String(_) => {}
    }
}

fn make_tag(
    asset_path: String,
    name: &str,
    engineering_unit: &str,
    data_type: DataType,
    interpolation_mode: InterpolationMode,
    deadband: f64,
    heartbeat_interval_ms: u64,
) -> Tag {
    let source_address = format!("ns={DEFAULT_NAMESPACE_INDEX};s={asset_path}");
    Tag {
        id: asset_path.clone(),
        name: name.to_owned(),
        asset_id: None,
        asset_path,
        engineering_unit: engineering_unit.to_owned(),
        data_type,
        interpolation_mode,
        deadband,
        heartbeat_interval_ms,
        source_address,
    }
}

/// Build `count` deterministic simulated Tags across realistic industrial Assets.
fn build_plant_catalog(count: usize) -> Vec<SimulatedTag> {
    let mut out = Vec::with_capacity(count);
    let mut unit: usize = 1;

    while out.len() < count {
        let phase_offset = (unit as f64 - 1.0) * 0.7;
        let tick_phase = ((unit - 1) * 7) as u64;
        let line_a = format!("Line{}", (unit - 1) * 2 + 1);
        let line_b = format!("Line{}", (unit - 1) * 2 + 2);
        let reactor = format!("Reactor{unit}");
        let pump_station = format!("PumpStation{unit}");
        let compressor = format!("Compressor{unit}");
        let tank_farm = format!("TankFarm{unit}");

        let batch = vec![
            SimulatedTag {
                tag: make_tag(
                    format!("PlantA/{line_a}/{reactor}/Temperature"),
                    "Reactor Temperature",
                    "°C",
                    DataType::Float,
                    InterpolationMode::Linear,
                    0.2,
                    10_000,
                ),
                profile: SignalProfile::SmoothAnalog {
                    base: 75.0,
                    amplitude: 10.0,
                    period_ticks: 120.0,
                    phase: phase_offset,
                    jitter: 0.15,
                    spike_magnitude: 45.0,
                },
            },
            SimulatedTag {
                tag: make_tag(
                    format!("PlantA/{line_a}/{reactor}/Pressure"),
                    "Reactor Pressure",
                    "bar",
                    DataType::Float,
                    InterpolationMode::Linear,
                    0.05,
                    5_000,
                ),
                profile: SignalProfile::FastAnalog {
                    base: 5.0,
                    amplitude: 0.9,
                    period_ticks: 30.0,
                    phase: phase_offset + 0.4,
                    jitter: 0.08,
                    spike_magnitude: 8.5,
                },
            },
            SimulatedTag {
                tag: make_tag(
                    format!("PlantA/{line_a}/{reactor}/AgitatorSpeed"),
                    "Agitator Speed",
                    "RPM",
                    DataType::Integer,
                    InterpolationMode::Linear,
                    5.0,
                    10_000,
                ),
                profile: SignalProfile::IntegerSpeed {
                    base: 1200,
                    amplitude: 50,
                    period_ticks: 90.0,
                    phase: phase_offset + 0.8,
                    jitter: 3,
                },
            },
            SimulatedTag {
                tag: make_tag(
                    format!("PlantA/{line_a}/{reactor}/MachineState"),
                    "Reactor Machine State",
                    "",
                    DataType::String,
                    InterpolationMode::Step,
                    0.0,
                    30_000,
                ),
                profile: SignalProfile::MachineState {
                    cycle_ticks: 100,
                    phase_ticks: tick_phase,
                },
            },
            SimulatedTag {
                tag: make_tag(
                    format!("PlantA/{line_a}/{pump_station}/FlowRate"),
                    "Pump Flow Rate",
                    "L/min",
                    DataType::Float,
                    InterpolationMode::Linear,
                    1.0,
                    10_000,
                ),
                profile: SignalProfile::CoupledFlow {
                    nominal_on: 120.0,
                    jitter: 1.2,
                    spike_magnitude: 90.0,
                    pump_period_ticks: 40,
                    pump_phase_ticks: tick_phase,
                },
            },
            SimulatedTag {
                tag: make_tag(
                    format!("PlantA/{line_a}/{pump_station}/PumpRunning"),
                    "Pump Running",
                    "",
                    DataType::Boolean,
                    InterpolationMode::Step,
                    0.0,
                    30_000,
                ),
                profile: SignalProfile::DiscreteBool {
                    period_ticks: 40,
                    phase_ticks: tick_phase,
                    duty_percent: 70,
                },
            },
            SimulatedTag {
                tag: make_tag(
                    format!("PlantA/{line_a}/{pump_station}/InletValveOpen"),
                    "Inlet Valve Open",
                    "",
                    DataType::Boolean,
                    InterpolationMode::Step,
                    0.0,
                    30_000,
                ),
                profile: SignalProfile::DiscreteBool {
                    period_ticks: 40,
                    phase_ticks: tick_phase,
                    duty_percent: 70,
                },
            },
            SimulatedTag {
                tag: make_tag(
                    format!("PlantA/{line_a}/{pump_station}/CycleCount"),
                    "Pump Cycle Count",
                    "cycles",
                    DataType::Integer,
                    InterpolationMode::Step,
                    0.0,
                    60_000,
                ),
                profile: SignalProfile::IntegerCounter {
                    pump_period_ticks: 40,
                    pump_phase_ticks: tick_phase,
                },
            },
            SimulatedTag {
                tag: make_tag(
                    format!("PlantA/{line_b}/{compressor}/Vibration"),
                    "Compressor Vibration",
                    "mm/s",
                    DataType::Float,
                    InterpolationMode::Linear,
                    0.05,
                    5_000,
                ),
                profile: SignalProfile::FastAnalog {
                    base: 2.2,
                    amplitude: 0.7,
                    period_ticks: 20.0,
                    phase: phase_offset + 1.1,
                    jitter: 0.12,
                    spike_magnitude: 14.0,
                },
            },
            SimulatedTag {
                tag: make_tag(
                    format!("PlantA/{line_b}/{compressor}/DischargeTemp"),
                    "Compressor Discharge Temp",
                    "°C",
                    DataType::Float,
                    InterpolationMode::Linear,
                    0.25,
                    10_000,
                ),
                profile: SignalProfile::SmoothAnalog {
                    base: 102.0,
                    amplitude: 12.0,
                    period_ticks: 150.0,
                    phase: phase_offset + 1.5,
                    jitter: 0.2,
                    spike_magnitude: 55.0,
                },
            },
            SimulatedTag {
                tag: make_tag(
                    format!("PlantA/{line_b}/{compressor}/MachineState"),
                    "Compressor Machine State",
                    "",
                    DataType::String,
                    InterpolationMode::Step,
                    0.0,
                    30_000,
                ),
                profile: SignalProfile::MachineState {
                    cycle_ticks: 120,
                    phase_ticks: tick_phase + 20,
                },
            },
            SimulatedTag {
                tag: make_tag(
                    format!("PlantA/Utilities/{tank_farm}/TankLevel"),
                    "Buffer Tank Level",
                    "%",
                    DataType::Float,
                    InterpolationMode::Linear,
                    0.3,
                    15_000,
                ),
                profile: SignalProfile::SmoothAnalog {
                    base: 55.0,
                    amplitude: 32.0,
                    period_ticks: 240.0,
                    phase: phase_offset + 2.0,
                    jitter: 0.1,
                    spike_magnitude: 35.0,
                },
            },
        ];

        for item in batch {
            if out.len() >= count {
                break;
            }
            out.push(item);
        }
        unit += 1;
    }

    out
}
