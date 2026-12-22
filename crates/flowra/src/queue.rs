use serde_json::{Value, json};
use std::collections::HashSet;

pub(crate) struct PendingJobs {
    ids: HashSet<String>,
    limit: usize,
}

impl PendingJobs {
    pub fn new(limit: usize) -> Self {
        Self {
            ids: HashSet::new(),
            limit,
        }
    }

    pub fn len(&self) -> usize {
        self.ids.len()
    }

    pub fn has(&self, id: &str) -> bool {
        self.ids.contains(id)
    }

    /// Stable identifier list for read-only management views.
    pub fn ids(&self) -> Vec<String> {
        let mut ids: Vec<_> = self.ids.iter().cloned().collect();
        ids.sort();
        ids
    }

    pub fn submit(&mut self, id: &str, has_workers: bool) -> Value {
        if !self.ids.contains(id) {
            if self.ids.len() >= self.limit {
                return json!({"event":"rejected", "job_id":id, "reason":"queue_full"});
            }
            self.ids.insert(id.to_owned());
        }
        self.status(id, has_workers)
    }

    pub fn status(&self, id: &str, has_workers: bool) -> Value {
        if !self.ids.contains(id) {
            return json!({"event":"rejected", "job_id":id, "reason":"job_not_found"});
        }
        let reason = if has_workers {
            "dispatch_unavailable"
        } else {
            "no_available_worker"
        };
        json!({"event":"job", "job_id":id, "state":"Pending", "reason":reason})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retries_at_capacity_do_not_replace_or_duplicate_jobs() {
        let mut jobs = PendingJobs::new(1);
        let first = jobs.submit("orders", false);
        assert_eq!(first["state"], "Pending");
        assert_eq!(jobs.submit("orders", false), first);
        assert_eq!(jobs.submit("other", false)["reason"], "queue_full");
        assert_eq!(jobs.status("other", false)["reason"], "job_not_found");
        assert_eq!(
            jobs.status("orders", true)["reason"],
            "dispatch_unavailable"
        );
        assert_eq!(jobs.status("orders", false), first);
        assert_eq!(jobs.len(), 1);
    }
}
