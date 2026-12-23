//! Output delivery levels.
//!
//! A task may declare more than one output. The overall guarantee is the
//! weakest declared level, never an optimistic maximum. Levels describe
//! observable effects, not implementation mechanism: a sink only qualifies
//! for [`OutputLevel::EndToEndExactlyOnce`] when the replayable source, its
//! durable progress and the target commit record are all coordinated and the
//! failure paths have been exercised by tests.

use serde::{Deserialize, Serialize};
use std::fmt;
use std::str::FromStr;

/// Delivery guarantee declared for one output.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OutputLevel {
    /// Input can be replayed; retries may repeat output visibly but never
    /// silently drop a record.
    AtLeastOnce,
    /// Deterministic per-key overwrite and delete with ordering protection;
    /// intermediate states may be visible during replay.
    PerKeyEventual,
    /// Replayable source, consistent state and a recoverable transactional
    /// output coordinated with the commit record; failure tests verify that
    /// retries do not repeat externally visible effects.
    EndToEndExactlyOnce,
}

impl OutputLevel {
    pub const ALL: [OutputLevel; 3] = [
        Self::AtLeastOnce,
        Self::PerKeyEventual,
        Self::EndToEndExactlyOnce,
    ];

    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AtLeastOnce => "at_least_once",
            Self::PerKeyEventual => "per_key_eventual",
            Self::EndToEndExactlyOnce => "end_to_end_exactly_once",
        }
    }
}

impl fmt::Display for OutputLevel {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for OutputLevel {
    type Err = ();

    fn from_str(text: &str) -> Result<Self, Self::Err> {
        match text {
            "at_least_once" => Ok(Self::AtLeastOnce),
            "per_key_eventual" => Ok(Self::PerKeyEventual),
            "end_to_end_exactly_once" => Ok(Self::EndToEndExactlyOnce),
            _ => Err(()),
        }
    }
}

/// Overall guarantee for several outputs, or `None` when there are no outputs.
pub fn minimum_output_level(levels: impl IntoIterator<Item = OutputLevel>) -> Option<OutputLevel> {
    levels.into_iter().min()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn levels_are_strictly_ordered_and_round_trip() {
        assert!(OutputLevel::AtLeastOnce < OutputLevel::PerKeyEventual);
        assert!(OutputLevel::PerKeyEventual < OutputLevel::EndToEndExactlyOnce);
        for level in OutputLevel::ALL {
            let json = serde_json::to_string(&level).unwrap();
            assert_eq!(json, format!("\"{}\"", level.as_str()));
            assert_eq!(
                json.trim_matches('"').parse::<OutputLevel>().unwrap(),
                level
            );
        }
        assert_eq!("exactly_once".parse::<OutputLevel>(), Err(()));
    }

    #[test]
    fn overall_level_is_the_weakest_output() {
        assert_eq!(minimum_output_level([]), None);
        assert_eq!(
            minimum_output_level([OutputLevel::EndToEndExactlyOnce]),
            Some(OutputLevel::EndToEndExactlyOnce)
        );
        assert_eq!(
            minimum_output_level([
                OutputLevel::EndToEndExactlyOnce,
                OutputLevel::AtLeastOnce,
                OutputLevel::PerKeyEventual,
            ]),
            Some(OutputLevel::AtLeastOnce)
        );
    }
}
