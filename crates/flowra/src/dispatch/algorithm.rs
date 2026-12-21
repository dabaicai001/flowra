use super::UnitResources;
use crate::config::valid_id;
use serde::{Deserialize, Serialize};
use std::cmp::Ordering;

pub const PROMOTION_MS: u64 = 30 * 60 * 1000;
pub const ALGORITHM_VERSION: &str = "1";

/// Priority decided by the submitter. `Critical` is never granted by waiting.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Priority {
    Low,
    #[default]
    Normal,
    High,
    Critical,
}

impl Priority {
    fn level(self) -> u8 {
        match self {
            Self::Low => 0,
            Self::Normal => 1,
            Self::High => 2,
            Self::Critical => 3,
        }
    }

    /// Promote one level per full 30-minute wait, capped at `High`.
    /// An explicitly critical job stays critical.
    pub fn promoted(self, waited_ms: u64) -> Self {
        if self == Self::Critical {
            return Self::Critical;
        }
        let steps = u64::min(waited_ms / PROMOTION_MS, 2) as u8;
        match (self.level() + steps).min(2) {
            0 => Self::Low,
            1 => Self::Normal,
            _ => Self::High,
        }
    }

    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "low" => Self::Low,
            "normal" => Self::Normal,
            "high" => Self::High,
            "critical" => Self::Critical,
            _ => return None,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AlgorithmRef {
    pub id: String,
    #[serde(default = "default_version")]
    pub version: String,
}

fn default_version() -> String {
    ALGORITHM_VERSION.to_owned()
}

impl Default for AlgorithmRef {
    fn default() -> Self {
        Self {
            id: "balanced".into(),
            version: default_version(),
        }
    }
}

impl AlgorithmRef {
    pub fn valid(&self) -> bool {
        matches!(
            self.id.as_str(),
            "balanced" | "spread" | "pack" | "round_robin"
        ) && self.version == ALGORITHM_VERSION
    }

    /// Parse `id` or `id@version` from the development console. Unknown
    /// identifiers are checked by `valid` so the scheduler can report
    /// `unsupported_algorithm` instead of silently selecting a default.
    pub fn parse(value: &str) -> Option<Self> {
        let (id, version) = value.split_once('@').unwrap_or((value, ALGORITHM_VERSION));
        let version_ok = (1..=16).contains(&version.len())
            && version
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'_'));
        (valid_id(id) && version_ok).then(|| Self {
            id: id.to_owned(),
            version: version.to_owned(),
        })
    }
}

/// Immutable view of one eligible Worker at the moment a unit is placed.
/// `remaining` is the balance after this unit is added and `job_units` counts
/// this job's already committed units on that Worker.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Candidate {
    pub worker: String,
    pub capacity: UnitResources,
    pub remaining: UnitResources,
    pub job_units: u32,
}

fn ratio_cmp(left: (u128, u128), right: (u128, u128)) -> Ordering {
    (left.0 * right.1).cmp(&(right.0 * left.1))
}

fn occupancy(candidate: &Candidate) -> (u128, u128) {
    let pairs = [
        (
            candidate
                .capacity
                .slots
                .saturating_sub(candidate.remaining.slots) as u128,
            candidate.capacity.slots as u128,
        ),
        (
            candidate
                .capacity
                .cpu_millis
                .saturating_sub(candidate.remaining.cpu_millis) as u128,
            candidate.capacity.cpu_millis as u128,
        ),
        (
            candidate
                .capacity
                .memory_mib
                .saturating_sub(candidate.remaining.memory_mib) as u128,
            candidate.capacity.memory_mib as u128,
        ),
    ];
    let mut worst = (0u128, 1u128);
    for pair in pairs {
        if ratio_cmp(worst, pair) == Ordering::Less {
            worst = pair;
        }
    }
    worst
}

/// Sum of remaining ratios for slots, CPU and memory after placement.
fn remaining_sum(candidate: &Candidate) -> (u128, u128) {
    let capacity = candidate.capacity;
    let remaining = candidate.remaining;
    let denominator =
        capacity.slots as u128 * capacity.cpu_millis as u128 * capacity.memory_mib as u128;
    let numerator =
        remaining.slots as u128 * capacity.cpu_millis as u128 * capacity.memory_mib as u128
            + remaining.cpu_millis as u128 * capacity.slots as u128 * capacity.memory_mib as u128
            + remaining.memory_mib as u128 * capacity.slots as u128 * capacity.cpu_millis as u128;
    (numerator, denominator)
}

fn validate_choice(snapshot: &[Candidate], choice: Option<&str>) -> Result<(), &'static str> {
    match choice {
        None => Ok(()),
        Some(worker) if snapshot.iter().any(|candidate| candidate.worker == worker) => Ok(()),
        Some(_) => Err("algorithm_invalid_result"),
    }
}

impl AlgorithmRef {
    fn comparator(&self, left: &Candidate, right: &Candidate) -> Option<Ordering> {
        match self.id.as_str() {
            "balanced" => Some(ratio_cmp(occupancy(left), occupancy(right))),
            "spread" => Some(
                left.job_units
                    .cmp(&right.job_units)
                    .then_with(|| ratio_cmp(occupancy(left), occupancy(right))),
            ),
            "pack" => Some(
                right
                    .job_units
                    .cmp(&left.job_units)
                    .then_with(|| ratio_cmp(remaining_sum(left), remaining_sum(right))),
            ),
            "round_robin" => None,
            _ => None,
        }
    }

    /// Pick a Worker from one already-filtered candidate snapshot. Equal
    /// scores fall back to the stable Worker ID order. The host validates the
    /// returned Worker is still in the snapshot, so a stale or fabricated
    /// result cannot bypass capacity and placement constraints.
    pub fn select(
        &self,
        snapshot: &[Candidate],
        cursor: Option<&str>,
    ) -> Result<Option<String>, &'static str> {
        if !self.valid() {
            return Err("unsupported_algorithm");
        }
        let mut ordered: Vec<&Candidate> = snapshot.iter().collect();
        ordered.sort_by(|left, right| left.worker.cmp(&right.worker));
        let choice = if self.id == "round_robin" {
            let start = cursor.map_or(0, |cur| {
                ordered.partition_point(|candidate| candidate.worker.as_str() <= cur)
            });
            ordered
                .get(start)
                .or_else(|| ordered.first())
                .map(|candidate| candidate.worker.clone())
        } else {
            ordered
                .iter()
                .copied()
                .min_by(|left, right| self.comparator(left, right).unwrap_or(Ordering::Equal))
                .map(|candidate| candidate.worker.clone())
        };
        validate_choice(snapshot, choice.as_deref())?;
        Ok(choice)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn candidate(
        worker: &str,
        capacity: UnitResources,
        remaining: UnitResources,
        job_units: u32,
    ) -> Candidate {
        Candidate {
            worker: worker.into(),
            capacity,
            remaining,
            job_units,
        }
    }

    fn amount(slots: u16, cpu: u32, memory: u64) -> UnitResources {
        UnitResources {
            slots,
            cpu_millis: cpu,
            memory_mib: memory,
        }
    }

    #[test]
    fn waiting_promotes_one_level_per_period_but_never_to_critical() {
        let minute = 60_000;
        assert_eq!(Priority::Low.promoted(0), Priority::Low);
        assert_eq!(Priority::Low.promoted(29 * minute + 59_999), Priority::Low);
        assert_eq!(Priority::Low.promoted(30 * minute), Priority::Normal);
        assert_eq!(Priority::Low.promoted(60 * minute), Priority::High);
        assert_eq!(Priority::Low.promoted(u64::MAX), Priority::High);
        assert_eq!(Priority::Normal.promoted(30 * minute), Priority::High);
        assert_eq!(Priority::High.promoted(300 * minute), Priority::High);
        assert_eq!(Priority::Critical.promoted(0), Priority::Critical);
        assert_eq!(Priority::Critical.promoted(u64::MAX), Priority::Critical);
        assert!(Priority::Low < Priority::Normal);
        assert!(Priority::Normal < Priority::High);
        assert!(Priority::High < Priority::Critical);
    }

    #[test]
    fn same_snapshot_spreads_or_packs_two_units_deterministically() {
        let capacity = amount(2, 2000, 2048);
        let unit = UnitResources::default();
        for id in ["spread", "pack"] {
            let algorithm = AlgorithmRef {
                id: id.into(),
                version: ALGORITHM_VERSION.into(),
            };
            let mut remaining = [capacity, capacity];
            let mut counts = [0u32, 0u32];
            let mut chosen = Vec::new();
            for _ in 0..2 {
                let snapshot: Vec<_> = ["a", "b"]
                    .iter()
                    .enumerate()
                    .map(|(index, worker)| {
                        candidate(
                            worker,
                            capacity,
                            remaining[index].checked_sub(&unit).unwrap(),
                            counts[index],
                        )
                    })
                    .collect();
                let worker = algorithm.select(&snapshot, None).unwrap().unwrap();
                let index = usize::from(worker == "b");
                remaining[index] = remaining[index].checked_sub(&unit).unwrap();
                counts[index] += 1;
                chosen.push(worker);
            }
            let expected = if id == "spread" {
                ["a", "b"]
            } else {
                ["a", "a"]
            };
            assert_eq!(chosen, expected, "{id}");
        }
    }

    #[test]
    fn balanced_prefers_lower_maximum_occupancy_and_round_robin_rotates() {
        // 75% and 25% occupancy before placement; the new unit is one slot,
        // 10% of CPU and 10% of memory.
        let capacity = amount(8, 4000, 4000);
        let snapshot = vec![
            candidate(
                "a",
                capacity,
                amount(8 - 6 - 1, 4000 - 3000 - 400, 4000 - 3000 - 400),
                0,
            ),
            candidate(
                "b",
                capacity,
                amount(8 - 2 - 1, 4000 - 1000 - 400, 4000 - 1000 - 400),
                0,
            ),
        ];
        let balanced = AlgorithmRef {
            id: "balanced".into(),
            version: ALGORITHM_VERSION.into(),
        };
        assert_eq!(
            balanced.select(&snapshot, None).unwrap().as_deref(),
            Some("b")
        );
        let round_robin = AlgorithmRef {
            id: "round_robin".into(),
            version: ALGORITHM_VERSION.into(),
        };
        assert_eq!(
            round_robin.select(&snapshot, None).unwrap().as_deref(),
            Some("a")
        );
        assert_eq!(
            round_robin.select(&snapshot, Some("a")).unwrap().as_deref(),
            Some("b")
        );
        assert_eq!(
            round_robin.select(&snapshot, Some("b")).unwrap().as_deref(),
            Some("a")
        );
    }

    #[test]
    fn invalid_results_and_algorithm_versions_are_rejected() {
        let capacity = amount(2, 2000, 2048);
        let snapshot = vec![candidate("a", capacity, capacity, 0)];
        assert_eq!(
            validate_choice(&snapshot, Some("ghost")),
            Err("algorithm_invalid_result")
        );
        assert_eq!(validate_choice(&snapshot, Some("a")), Ok(()));
        assert_eq!(validate_choice(&snapshot, None), Ok(()));

        let unknown = AlgorithmRef {
            id: "legacy".into(),
            version: "1".into(),
        };
        assert!(!unknown.valid());
        assert_eq!(
            unknown.select(&snapshot, None),
            Err("unsupported_algorithm")
        );
        let old_version = AlgorithmRef {
            id: "spread".into(),
            version: "0".into(),
        };
        assert!(!old_version.valid());
        assert_eq!(
            old_version.select(&snapshot, None),
            Err("unsupported_algorithm")
        );
        assert!(AlgorithmRef::default().valid());
        assert_eq!(
            AlgorithmRef::parse("pack@1"),
            Some(AlgorithmRef {
                id: "pack".into(),
                version: "1".into()
            })
        );
        assert_eq!(
            AlgorithmRef::parse("spread"),
            Some(AlgorithmRef {
                id: "spread".into(),
                version: "1".into()
            })
        );
        assert!(AlgorithmRef::parse("bad id@1").is_none());
        assert!(AlgorithmRef::parse("spread@bad/version").is_none());
    }
}
