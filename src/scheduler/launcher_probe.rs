//! Launcher spawn planning: which databases get a scheduler this pass.
//!
//! The launcher connects to `postgres` and cannot read another database's
//! `pg_extension`, so it learns whether pg_trickle is installed in a database
//! by starting a scheduler there; the worker exits at once when the extension
//! is missing. Every database that never had a scheduler shares the same
//! `skip_ttl` back-off, so before this module they all came due in the same
//! pass and the launcher started one worker per database in the same
//! millisecond (35 at once every 5 minutes on a cluster with 35 such
//! databases), which exhausted `max_worker_processes`.
//!
//! [`plan_launcher_spawns`] keeps the launcher's back-off rules and caps how
//! many of those probes run per pass (`pg_trickle.launcher_probe_batch`).
//! Respawns of databases that already had a scheduler are never capped.
//!
//! This module is plain Rust with no PostgreSQL dependency, so its tests run
//! without a server.

use std::cmp::Reverse;
use std::time::Duration;

/// A database the launcher saw without a running scheduler.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LauncherCandidate<'a> {
    pub db: &'a str,
    /// A scheduler ran in this database earlier in this launcher session
    /// (crash or DROP/CREATE EXTENSION case).
    pub had_scheduler: bool,
    /// Time since the launcher last tried to spawn a scheduler here; `None`
    /// when it never tried or the back-off cache was cleared.
    pub since_last_attempt: Option<Duration>,
}

/// What the launcher spawns in one pass.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct LauncherSpawnPlan<'a> {
    /// Databases that had a scheduler before and whose `retry_ttl` expired.
    /// Never limited by the probe batch.
    pub respawns: Vec<&'a str>,
    /// Databases never seen with a scheduler whose `skip_ttl` expired,
    /// oldest attempt first, at most `probe_batch` of them.
    pub probes: Vec<&'a str>,
    /// Probes that were due but did not fit in this pass.
    pub deferred: usize,
}

/// Plans one launcher pass.
///
/// `probe_batch` is the maximum number of probes (databases never seen with
/// a scheduler); `0` means no limit, the behaviour before the cap. Probes are
/// ordered by the oldest attempt: never attempted first, then the longest
/// time since the last attempt; ties keep the order of `candidates`.
pub fn plan_launcher_spawns<'a>(
    candidates: &[LauncherCandidate<'a>],
    skip_ttl: Duration,
    retry_ttl: Duration,
    probe_batch: usize,
) -> LauncherSpawnPlan<'a> {
    let mut plan = LauncherSpawnPlan::default();
    let mut due_probes: Vec<&LauncherCandidate<'a>> = Vec::new();

    for candidate in candidates {
        let ttl = if candidate.had_scheduler {
            retry_ttl
        } else {
            skip_ttl
        };
        let due = candidate
            .since_last_attempt
            .is_none_or(|elapsed| elapsed >= ttl);
        if !due {
            continue;
        }
        if candidate.had_scheduler {
            plan.respawns.push(candidate.db);
        } else {
            due_probes.push(candidate);
        }
    }

    // Stable sort: never attempted (None -> Duration::MAX) first, then the
    // longest wait.
    due_probes.sort_by_key(|c| Reverse(c.since_last_attempt.unwrap_or(Duration::MAX)));

    let take = if probe_batch == 0 {
        due_probes.len()
    } else {
        probe_batch.min(due_probes.len())
    };
    plan.deferred = due_probes.len() - take;
    plan.probes = due_probes[..take].iter().map(|c| c.db).collect();
    plan
}

/// Steady-state wait between launcher passes.
pub const LAUNCHER_STEADY_WAIT: Duration = Duration::from_secs(60);
/// Short wait used after an install-epoch change and while probes are
/// deferred, so a database that just ran CREATE EXTENSION is still found
/// within `ceil(due_probes / probe_batch)` short passes.
pub const LAUNCHER_CATCH_UP_WAIT: Duration = Duration::from_secs(10);

/// How long the launcher sleeps after a pass.
pub fn launcher_wait(epoch_changed: bool, deferred: usize) -> Duration {
    if epoch_changed || deferred > 0 {
        LAUNCHER_CATCH_UP_WAIT
    } else {
        LAUNCHER_STEADY_WAIT
    }
}

/// Whether the launcher logs the aggregated WARNING for the probes of this
/// pass that found no free background worker slot.
///
/// A failed probe is retried on the next pass and logged per database at
/// DEBUG1 only. Right after a launcher start no database is known to have a
/// scheduler, so a database that does have the extension is probed like the
/// others; without this WARNING a shortage of `max_worker_processes` would
/// keep its scheduler down with nothing at the default log level. It fires on
/// the first pass with failed probes and then at most once per `interval`
/// (the launcher passes `skip_ttl`), never on a pass without failures.
pub fn should_warn_failed_probes(
    failed_probes: usize,
    since_last_warning: Option<Duration>,
    interval: Duration,
) -> bool {
    failed_probes > 0 && since_last_warning.is_none_or(|elapsed| elapsed >= interval)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    const SKIP: Duration = Duration::from_secs(300);
    const RETRY: Duration = Duration::from_secs(15);

    fn probe(db: &str, since: Option<u64>) -> LauncherCandidate<'_> {
        LauncherCandidate {
            db,
            had_scheduler: false,
            since_last_attempt: since.map(Duration::from_secs),
        }
    }

    fn respawn(db: &str, since: Option<u64>) -> LauncherCandidate<'_> {
        LauncherCandidate {
            db,
            had_scheduler: true,
            since_last_attempt: since.map(Duration::from_secs),
        }
    }

    #[test]
    fn caps_probes_at_the_batch_oldest_attempt_first() {
        let candidates = [
            probe("recent", Some(310)),
            probe("never_a", None),
            probe("oldest", Some(900)),
            probe("never_b", None),
            probe("middle", Some(400)),
        ];
        let plan = plan_launcher_spawns(&candidates, SKIP, RETRY, 3);
        assert_eq!(plan.probes, vec!["never_a", "never_b", "oldest"]);
        assert_eq!(plan.deferred, 2);
        assert!(plan.respawns.is_empty());
    }

    #[test]
    fn ties_keep_discovery_order() {
        let candidates = [probe("c", None), probe("a", None), probe("b", None)];
        let plan = plan_launcher_spawns(&candidates, SKIP, RETRY, 2);
        assert_eq!(plan.probes, vec!["c", "a"]);
        assert_eq!(plan.deferred, 1);
    }

    /// Short slices are insertion-sorted, which keeps ties in order even
    /// with an unstable sort; this one is long and mixed enough that only a
    /// stable sort keeps the discovery order inside each tie group.
    #[test]
    fn ties_keep_discovery_order_on_a_long_mixed_list() {
        let names: Vec<String> = (0..64).map(|i| format!("db{i:02}")).collect();
        let candidates: Vec<_> = names
            .iter()
            .enumerate()
            .map(|(i, n)| probe(n, if i % 2 == 0 { None } else { Some(400) }))
            .collect();
        let plan = plan_launcher_spawns(&candidates, SKIP, RETRY, 0);
        let never: Vec<&str> = names.iter().step_by(2).map(String::as_str).collect();
        let older: Vec<&str> = names
            .iter()
            .skip(1)
            .step_by(2)
            .map(String::as_str)
            .collect();
        assert_eq!(plan.probes[..32], never[..]);
        assert_eq!(plan.probes[32..], older[..]);
    }

    #[test]
    fn failed_probe_warning_is_rate_limited() {
        let interval = SKIP;
        // First pass with failures warns.
        assert!(should_warn_failed_probes(1, None, interval));
        // Not again before the interval.
        assert!(!should_warn_failed_probes(
            4,
            Some(Duration::ZERO),
            interval
        ));
        assert!(!should_warn_failed_probes(
            4,
            Some(interval - Duration::from_millis(1)),
            interval
        ));
        // Again once the interval has passed.
        assert!(should_warn_failed_probes(2, Some(interval), interval));
        assert!(should_warn_failed_probes(
            2,
            Some(interval + Duration::from_secs(60)),
            interval
        ));
    }

    #[test]
    fn no_failed_probe_warning_without_failures() {
        assert!(!should_warn_failed_probes(0, None, SKIP));
        assert!(!should_warn_failed_probes(0, Some(SKIP * 10), SKIP));
    }

    #[test]
    fn databases_that_had_a_scheduler_are_never_capped() {
        let candidates = [
            respawn("crashed_1", Some(20)),
            probe("never", None),
            respawn("crashed_2", None),
            respawn("crashed_3", Some(15)),
        ];
        let plan = plan_launcher_spawns(&candidates, SKIP, RETRY, 1);
        assert_eq!(plan.respawns, vec!["crashed_1", "crashed_2", "crashed_3"]);
        assert_eq!(plan.probes, vec!["never"]);
        assert_eq!(plan.deferred, 0);
    }

    #[test]
    fn back_off_is_kept_for_both_kinds() {
        let candidates = [
            respawn("crashed_wait", Some(14)),
            respawn("crashed_due", Some(15)),
            probe("probe_wait", Some(299)),
            probe("probe_due", Some(300)),
        ];
        let plan = plan_launcher_spawns(&candidates, SKIP, RETRY, 4);
        assert_eq!(plan.respawns, vec!["crashed_due"]);
        assert_eq!(plan.probes, vec!["probe_due"]);
        assert_eq!(plan.deferred, 0);
    }

    #[test]
    fn zero_batch_means_no_limit() {
        let names: Vec<String> = (0..35).map(|i| format!("db{i}")).collect();
        let candidates: Vec<_> = names.iter().map(|n| probe(n, None)).collect();
        let plan = plan_launcher_spawns(&candidates, SKIP, RETRY, 0);
        assert_eq!(plan.probes.len(), 35);
        assert_eq!(plan.deferred, 0);
    }

    #[test]
    fn wait_is_short_only_after_an_epoch_change_or_with_deferred_probes() {
        assert_eq!(launcher_wait(false, 0), LAUNCHER_STEADY_WAIT);
        assert_eq!(launcher_wait(true, 0), LAUNCHER_CATCH_UP_WAIT);
        assert_eq!(launcher_wait(false, 3), LAUNCHER_CATCH_UP_WAIT);
    }

    /// 35 databases without the extension (the cluster in #364), one hour of
    /// launcher passes, with the back-off cache cleared once halfway (DAG or
    /// install-epoch signal). Checks the cap, the probe cadence and how fast
    /// every database is probed again after the clear.
    #[test]
    fn thirty_five_databases_are_probed_in_batches_and_none_starves() {
        let names: Vec<String> = (0..35).map(|i| format!("db{i}")).collect();
        let batch = 4;
        let clear_at = 1800u64;
        let mut cleared_at: Option<u64> = None;
        let mut now = 0u64;
        let mut last_attempt: HashMap<&str, u64> = HashMap::new();
        let mut probed_at: HashMap<&str, Vec<u64>> = HashMap::new();

        while now < 3600 {
            let mut epoch_changed = false;
            if cleared_at.is_none() && now >= clear_at {
                last_attempt.clear();
                cleared_at = Some(now);
                epoch_changed = true;
            }
            let candidates: Vec<_> = names
                .iter()
                .map(|n| LauncherCandidate {
                    db: n.as_str(),
                    had_scheduler: false,
                    since_last_attempt: last_attempt
                        .get(n.as_str())
                        .map(|t| Duration::from_secs(now - t)),
                })
                .collect();
            let plan = plan_launcher_spawns(&candidates, SKIP, RETRY, batch);
            assert!(
                plan.probes.len() <= batch,
                "{} probes at {now} s",
                plan.probes.len()
            );
            for db in &plan.probes {
                last_attempt.insert(db, now);
                probed_at.entry(db).or_default().push(now);
            }
            now += launcher_wait(epoch_changed, plan.deferred).as_secs();
        }

        let cleared_at = cleared_at.expect("clear happened");
        for name in &names {
            let times = &probed_at[name.as_str()];
            for pair in times.windows(2) {
                let gap = pair[1] - pair[0];
                if pair[0] < cleared_at && pair[1] >= cleared_at {
                    continue;
                }
                assert!(gap >= SKIP.as_secs(), "{name} probed again after {gap} s");
                assert!(gap <= SKIP.as_secs() + 60, "{name} waited {gap} s");
            }
            let first_after_clear = times
                .iter()
                .find(|t| **t >= cleared_at)
                .expect("probed after clear");
            assert!(
                first_after_clear - cleared_at <= 90,
                "{name} probed {} s after the clear",
                first_after_clear - cleared_at
            );
        }
    }
}
