//! Transaction-scoped advisory locks (`pg_advisory_xact_lock`, `pg_try_advisory_xact_lock`),
//! process-wide per database file.
//!
//! DBOS uses these to serialize queue claims against shared concurrency budgets. Locks are held
//! until the owning connection's transaction ends, matching PostgreSQL's xact-scoped advisory locks.

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, LazyLock};

use parking_lot::Mutex;

static NEXT_OWNER: AtomicU64 = AtomicU64::new(1);
static XACT_REGISTRY: LazyLock<Mutex<HashMap<XactLockKey, u64>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

#[derive(Clone, Debug, Eq, PartialEq, Hash)]
struct XactLockKey {
    database: Arc<str>,
    key: i64,
}

/// Per-connection bookkeeping for transaction advisory locks.
#[derive(Clone, Debug)]
pub(crate) struct AdvisoryXactSession {
    owner: u64,
    database: Arc<str>,
    held: Arc<Mutex<Vec<i64>>>,
}

impl AdvisoryXactSession {
    pub(crate) fn new(database: &str) -> Self {
        Self {
            owner: NEXT_OWNER.fetch_add(1, Ordering::Relaxed),
            database: Arc::from(database),
            held: Arc::new(Mutex::new(Vec::new())),
        }
    }

    /// PostgreSQL `pg_try_advisory_xact_lock`: non-blocking; same session may take the same key twice.
    pub(crate) fn try_lock(&self, key: i64) -> bool {
        let registry_key = XactLockKey {
            database: Arc::clone(&self.database),
            key,
        };
        let mut registry = XACT_REGISTRY.lock();
        if let Some(&owner) = registry.get(&registry_key) {
            return owner == self.owner;
        }
        registry.insert(registry_key, self.owner);
        self.held.lock().push(key);
        true
    }

    /// PostgreSQL `pg_advisory_xact_lock`: blocks until the lock is acquired.
    pub(crate) fn lock(&self, key: i64) {
        while !self.try_lock(key) {
            std::thread::sleep(std::time::Duration::from_millis(5));
        }
    }

    pub(crate) fn release_all(&self) {
        let keys = std::mem::take(&mut *self.held.lock());
        if keys.is_empty() {
            return;
        }
        let mut registry = XACT_REGISTRY.lock();
        for key in keys {
            let registry_key = XactLockKey {
                database: Arc::clone(&self.database),
                key,
            };
            if registry.get(&registry_key) == Some(&self.owner) {
                registry.remove(&registry_key);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;
    use std::thread;
    use std::time::{Duration, Instant};

    #[test]
    fn lock_blocks_until_peer_releases() {
        let a = AdvisoryXactSession::new("lock-test-db");
        let b = Arc::new(AdvisoryXactSession::new("lock-test-db"));
        assert!(a.try_lock(77));
        let waiter = Arc::clone(&b);
        let handle = thread::spawn(move || {
            waiter.lock(77);
        });
        thread::sleep(Duration::from_millis(30));
        assert!(
            !handle.is_finished(),
            "second session should block on the held xact lock"
        );
        a.release_all();
        let started = Instant::now();
        handle.join().expect("waiter thread");
        assert!(
            started.elapsed() < Duration::from_secs(2),
            "waiter should unblock promptly after release"
        );
        assert!(b.try_lock(77));
        b.release_all();
    }
}