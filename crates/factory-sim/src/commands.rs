use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum CommandError {
    #[error("unknown command: {0} (type 'help' for available commands)")]
    Unknown(String),
    #[error("invalid arguments: {0}")]
    InvalidArgs(String),
}

/// Target for an interactive Fault command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FaultTarget {
    All,
    Tag(String),
}

impl FaultTarget {
    fn parse(token: &str) -> Self {
        if token.eq_ignore_ascii_case("all") {
            Self::All
        } else {
            Self::Tag(token.to_owned())
        }
    }
}

/// Interactive Fault kinds that can be injected live onto Tags.
#[derive(Debug, Clone, PartialEq)]
pub enum FaultKind {
    Bad,
    Uncertain,
    Spike(Option<f64>),
    Freeze,
}

/// Commands accepted from interactive stdin or programmatic handles.
#[derive(Debug, Clone, PartialEq)]
pub enum SimCommand {
    Help,
    Status,
    List,
    SetFailureRate(f64),
    SetSpikeRate(f64),
    SetChaosRate(f64),
    SetDropRate(f64),
    SetRateMs(u64),
    InjectFault {
        target: FaultTarget,
        fault: FaultKind,
    },
    ClearFault {
        target: FaultTarget,
    },
    Disconnect {
        duration_ms: Option<u64>,
    },
    Reconnect,
    Quit,
}

impl SimCommand {
    /// Parse a single line of interactive stdin input.
    /// Empty lines and `#` comments return `Ok(None)`.
    pub fn parse(line: &str) -> Result<Option<Self>, CommandError> {
        let trimmed = line.trim();
        if trimmed.is_empty() || trimmed.starts_with('#') {
            return Ok(None);
        }

        let parts: Vec<&str> = trimmed.split_whitespace().collect();
        match parts[0].to_ascii_lowercase().as_str() {
            "help" | "?" => Ok(Some(Self::Help)),
            "status" => Ok(Some(Self::Status)),
            "list" | "tags" => Ok(Some(Self::List)),
            "quit" | "exit" => Ok(Some(Self::Quit)),
            "reconnect" => Ok(Some(Self::Reconnect)),
            "disconnect" => {
                if parts.len() > 2 {
                    return Err(CommandError::InvalidArgs(
                        "usage: disconnect [duration_ms]".into(),
                    ));
                }
                let duration_ms = if parts.len() == 2 {
                    let ms = parts[1].parse::<u64>().map_err(|_| {
                        CommandError::InvalidArgs(format!("invalid duration_ms: {}", parts[1]))
                    })?;
                    Some(ms)
                } else {
                    None
                };
                Ok(Some(Self::Disconnect { duration_ms }))
            }
            "set" => {
                if parts.len() != 3 {
                    return Err(CommandError::InvalidArgs(
                        "usage: set <failure-rate|spike-rate|chaos-rate|drop-rate|rate-ms> <value>"
                            .into(),
                    ));
                }
                let key = parts[1].to_ascii_lowercase();
                match key.as_str() {
                    "failure-rate" | "failure_rate" => {
                        Ok(Some(Self::SetFailureRate(parse_rate(parts[2])?)))
                    }
                    "spike-rate" | "spike_rate" => {
                        Ok(Some(Self::SetSpikeRate(parse_rate(parts[2])?)))
                    }
                    "chaos-rate" | "chaos_rate" => {
                        Ok(Some(Self::SetChaosRate(parse_rate(parts[2])?)))
                    }
                    "drop-rate" | "drop_rate" => Ok(Some(Self::SetDropRate(parse_rate(parts[2])?))),
                    "rate-ms" | "rate_ms" => {
                        let ms = parts[2].parse::<u64>().map_err(|_| {
                            CommandError::InvalidArgs(format!("invalid rate-ms: {}", parts[2]))
                        })?;
                        if ms == 0 {
                            return Err(CommandError::InvalidArgs("rate-ms must be >= 1".into()));
                        }
                        Ok(Some(Self::SetRateMs(ms)))
                    }
                    other => Err(CommandError::InvalidArgs(format!(
                        "unknown scenario parameter: {other}"
                    ))),
                }
            }
            "fault" => {
                if parts.len() < 3 {
                    return Err(CommandError::InvalidArgs(
                        "usage: fault <bad|uncertain|spike|freeze> <tag_id|all> [magnitude]".into(),
                    ));
                }
                let target = FaultTarget::parse(parts[2]);
                match parts[1].to_ascii_lowercase().as_str() {
                    "bad" => Ok(Some(Self::InjectFault {
                        target,
                        fault: FaultKind::Bad,
                    })),
                    "uncertain" => Ok(Some(Self::InjectFault {
                        target,
                        fault: FaultKind::Uncertain,
                    })),
                    "freeze" => Ok(Some(Self::InjectFault {
                        target,
                        fault: FaultKind::Freeze,
                    })),
                    "spike" => {
                        let magnitude = if parts.len() >= 4 {
                            let m = parts[3].parse::<f64>().map_err(|_| {
                                CommandError::InvalidArgs(format!(
                                    "invalid spike magnitude: {}",
                                    parts[3]
                                ))
                            })?;
                            if !m.is_finite() {
                                return Err(CommandError::InvalidArgs(
                                    "spike magnitude must be finite".into(),
                                ));
                            }
                            Some(m)
                        } else {
                            None
                        };
                        Ok(Some(Self::InjectFault {
                            target,
                            fault: FaultKind::Spike(magnitude),
                        }))
                    }
                    other => Err(CommandError::InvalidArgs(format!(
                        "unknown fault kind: {other} (expected bad, uncertain, spike, freeze)"
                    ))),
                }
            }
            "clear" => {
                if parts.len() != 2 {
                    return Err(CommandError::InvalidArgs(
                        "usage: clear <tag_id|all>".into(),
                    ));
                }
                Ok(Some(Self::ClearFault {
                    target: FaultTarget::parse(parts[1]),
                }))
            }
            other => Err(CommandError::Unknown(other.to_owned())),
        }
    }

    pub fn help_text() -> &'static str {
        "\
Factory Simulator interactive commands:
  help                                         Show this command list
  status                                       Show active Scenario parameters and Faults
  list                                         List simulated Tags and active Faults
  set failure-rate <0.0..=1.0>                 Adjust Bad/Uncertain sensor failure rate
  set spike-rate <0.0..=1.0>                   Adjust analog spike injection rate
  set chaos-rate <0.0..=1.0>                   Adjust combined chaos Fault rate
  set drop-rate <0.0..=1.0>                    Adjust communication drop rate
  set rate-ms <ms>                             Adjust sampling cadence in milliseconds
  fault bad <tag_id|all>                       Inject Bad Quality Code Fault
  fault uncertain <tag_id|all>                 Inject Uncertain Quality Code Fault
  fault spike <tag_id|all> [magnitude]         Inject analog value spike Fault
  fault freeze <tag_id|all>                    Freeze Tag value at current reading
  clear <tag_id|all>                           Clear targeted Fault(s)
  disconnect [duration_ms]                     Stop OPC UA server (auto-restart if duration given)
  reconnect                                    Restart OPC UA server if disconnected
  quit                                         Shut down Factory Simulator"
    }
}

fn parse_rate(raw: &str) -> Result<f64, CommandError> {
    let val = raw
        .parse::<f64>()
        .map_err(|_| CommandError::InvalidArgs(format!("invalid rate: {raw}")))?;
    if !val.is_finite() || !(0.0..=1.0).contains(&val) {
        return Err(CommandError::InvalidArgs(format!(
            "rate must be within 0.0..=1.0 (got {val})"
        )));
    }
    Ok(val)
}
