//! Test-only callbacks inside the pool's transitions, waits and releases.
//!
//! A race between two threads can only be forced at a point inside the pool, so the pool calls
//! these hooks there; compiled only in tests, they cost the release build nothing.

use std::sync::Mutex;

use super::PoolState;

/// Test-only callbacks at the points of a transition, a wait or a release that a race needs
/// to hit.
#[derive(Default)]
pub(super) struct Hooks {
    before_lock: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    under_lock: std::sync::OnceLock<Box<dyn Fn() + Send + Sync>>,
    before_health_recheck: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    before_check_recheck: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    before_take_trial: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    after_failed_pick: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    before_slot_free: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    before_pool_count: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    before_queue_wake: Mutex<Option<Box<dyn FnOnce() + Send>>>,
    on_header_hold: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl std::fmt::Debug for Hooks {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Hooks")
    }
}

impl Hooks {
    pub(super) fn run_before_lock(&self) {
        // Taken before it runs, so the hook may itself apply a transition.
        let hook = take_hook(&self.before_lock);
        if let Some(hook) = hook {
            hook();
        }
    }

    pub(super) fn run_under_lock(&self) {
        if let Some(hook) = self.under_lock.get() {
            hook();
        }
    }

    pub(super) fn run_before_health_recheck(&self) {
        // Taken before it runs, so the hook may itself apply a transition.
        let hook = take_hook(&self.before_health_recheck);
        if let Some(hook) = hook {
            hook();
        }
    }

    pub(super) fn run_before_check_recheck(&self) {
        // Taken before it runs, so the hook may itself apply a transition.
        let hook = take_hook(&self.before_check_recheck);
        if let Some(hook) = hook {
            hook();
        }
    }

    pub(super) fn run_before_take_trial(&self) {
        let hook = take_hook(&self.before_take_trial);
        if let Some(hook) = hook {
            hook();
        }
    }

    pub(super) fn run_after_failed_pick(&self) {
        // Taken before it runs, so the hook may poll a waiter that runs a hook of its own.
        let hook = take_hook(&self.after_failed_pick);
        if let Some(hook) = hook {
            hook();
        }
    }

    pub(super) fn run_before_slot_free(&self) {
        let hook = take_hook(&self.before_slot_free);
        if let Some(hook) = hook {
            hook();
        }
    }

    pub(super) fn run_before_pool_count(&self) {
        let hook = take_hook(&self.before_pool_count);
        if let Some(hook) = hook {
            hook();
        }
    }

    pub(super) fn run_before_queue_wake(&self) {
        // Taken before it runs, so the hook may itself drop a slot.
        let hook = take_hook(&self.before_queue_wake);
        if let Some(hook) = hook {
            hook();
        }
    }

    pub(crate) fn run_on_header_hold(&self) {
        let hook = take_hook(&self.on_header_hold);
        if let Some(hook) = hook {
            hook();
        }
    }
}

fn take_hook(slot: &Mutex<Option<Box<dyn FnOnce() + Send>>>) -> Option<Box<dyn FnOnce() + Send>> {
    // Poison is ignored: a test that panicked in a hook has already failed.
    slot.lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .take()
}

impl PoolState {
    /// Runs `hook` once, after a transition into or out of Healthy is refused lock-free and
    /// before it takes the lock.
    pub(super) fn before_lock(&self, hook: impl FnOnce() + Send + 'static) {
        *self
            .hooks
            .before_lock
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Box::new(hook));
    }

    /// Runs `hook` at every committed crossing of Healthy, under the lock, after the
    /// compare-and-swap and before the count. Installed once.
    pub(super) fn under_lock(&self, hook: impl Fn() + Send + Sync + 'static) {
        let installed = self.hooks.under_lock.set(Box::new(hook)).is_ok();
        assert!(installed, "the under-lock hook of a pool is installed once");
    }

    /// Runs `hook` once, after a pick took a slot and loaded `ejection_epoch`, and before it
    /// reads the health word again or, for a trial, takes the trial token.
    pub(super) fn before_health_recheck(&self, hook: impl FnOnce() + Send + 'static) {
        *self
            .hooks
            .before_health_recheck
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Box::new(hook));
    }

    /// Runs `hook` once, in `Pool::check`, after a canary took its slot (if any) and before
    /// the health word is read again to discard a check whose upstream was ejected.
    pub(super) fn before_check_recheck(&self, hook: impl FnOnce() + Send + 'static) {
        *self
            .hooks
            .before_check_recheck
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Box::new(hook));
    }

    /// Runs `hook` once, after a pick took a slot on a probation upstream and before it takes
    /// the trial token.
    pub(super) fn before_take_trial(&self, hook: impl FnOnce() + Send + 'static) {
        *self
            .hooks
            .before_take_trial
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Box::new(hook));
    }

    /// Runs `hook` once, after a queued waiter's pick failed and before it awaits its
    /// notification.
    pub(super) fn after_failed_pick(&self, hook: impl FnOnce() + Send + 'static) {
        *self
            .hooks
            .after_failed_pick
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Box::new(hook));
    }

    /// Runs `hook` once, in a slot's drop, after it gave back its trial token and before it
    /// gives back the slot.
    pub(super) fn before_slot_free(&self, hook: impl FnOnce() + Send + 'static) {
        *self
            .hooks
            .before_slot_free
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Box::new(hook));
    }

    /// Runs `hook` once, in a slot's drop, between freeing the slot and counting the pools.
    pub(super) fn before_pool_count(&self, hook: impl FnOnce() + Send + 'static) {
        *self
            .hooks
            .before_pool_count
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Box::new(hook));
    }

    /// Runs `hook` once, in a slot's drop, right before it wakes the queue.
    ///
    /// The slot is free by then, and whether to wake one waiter or all of them is decided.
    pub(super) fn before_queue_wake(&self, hook: impl FnOnce() + Send + 'static) {
        *self
            .hooks
            .before_queue_wake
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Box::new(hook));
    }

    /// Runs `hook` once, when a request on this pool enters the SSE header hold.
    pub(crate) fn on_header_hold(&self, hook: impl FnOnce() + Send + 'static) {
        *self
            .hooks
            .on_header_hold
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Box::new(hook));
    }
}
