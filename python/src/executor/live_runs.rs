//! The runs this process is executing right now.
//!
//! A run's status in storage only says what its executor last wrote. When the
//! executor's process dies (a pod replaced mid-run, an OOM kill), the record
//! stays `Started` and nothing ever ends it. Cancel uses this registry to tell
//! a live in-process run, which ends itself once it sees the cancel flag, from
//! one that no executor will finish.

use std::collections::HashMap;
use std::sync::{LazyLock, Mutex};

static LIVE_RUNS: LazyLock<Mutex<HashMap<String, usize>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Marks `run_id` live in this process until dropped. Take it before the run's
/// `Started` record is written, and keep it until the launch ends: a cancel
/// in between would otherwise end a run that is about to execute. Counted, so
/// a launch's guard and the one `run_lifecycle` takes can overlap.
pub(crate) struct LiveRunGuard {
    run_id: String,
}

impl LiveRunGuard {
    pub(crate) fn enter(run_id: &str) -> Self {
        *LIVE_RUNS
            .lock()
            .unwrap()
            .entry(run_id.to_string())
            .or_insert(0) += 1;
        Self {
            run_id: run_id.to_string(),
        }
    }
}

impl Drop for LiveRunGuard {
    fn drop(&mut self) {
        let mut live = LIVE_RUNS.lock().unwrap();
        if let Some(count) = live.get_mut(&self.run_id) {
            *count -= 1;
            if *count == 0 {
                live.remove(&self.run_id);
            }
        }
    }
}

/// Whether this process is executing `run_id`.
pub(crate) fn is_live(run_id: &str) -> bool {
    LIVE_RUNS.lock().unwrap().contains_key(run_id)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_run_is_live_until_its_last_guard_drops() {
        let run_id = "live-runs-test";
        assert!(!is_live(run_id));
        let first = LiveRunGuard::enter(run_id);
        let second = LiveRunGuard::enter(run_id);
        assert!(is_live(run_id));
        drop(first);
        assert!(is_live(run_id));
        drop(second);
        assert!(!is_live(run_id));
    }
}
