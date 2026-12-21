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

    pub fn submit(&mut self, id: &str) -> Value {
        if !self.ids.contains(id) {
            if self.ids.len() >= self.limit {
                return json!({"event":"rejected", "job_id":id, "reason":"queue_full"});
            }
            self.ids.insert(id.to_owned());
        }
        self.status(id)
    }

    pub fn status(&self, id: &str) -> Value {
        if !self.ids.contains(id) {
            return json!({"event":"rejected", "job_id":id, "reason":"job_not_found"});
        }
        // F01 has no worker registry or execution path.
        json!({"event":"job", "job_id":id, "state":"Pending", "reason":"no_available_worker"})
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retries_at_capacity_do_not_replace_or_duplicate_jobs() {
        let mut jobs = PendingJobs::new(1);
        let first = jobs.submit("orders");
        assert_eq!(first["state"], "Pending");
        assert_eq!(jobs.submit("orders"), first);
        assert_eq!(jobs.submit("other")["reason"], "queue_full");
        assert_eq!(jobs.status("other")["reason"], "job_not_found");
        assert_eq!(jobs.status("orders"), first);
        assert_eq!(jobs.len(), 1);
    }
}
