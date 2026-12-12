//! The sampler of the admission table and the spawn of its task.

use crate::daemon::state;
use std::sync::{Mutex, Weak};
use std::time::Duration;

use super::Inner;

use n0_future::{task, time};
/// One timer for the whole table, ending with it.
pub(crate) fn spawn_sampler(table: Weak<Mutex<Inner>>, period: Duration) {
    task::spawn(async move {
        loop {
            time::sleep(period).await;
            state::note_sampler_wake();
            let Some(table) = table.upgrade() else {
                return;
            };
            let mut inner = table.lock().expect("signal admission poisoned");
            if inner.closed {
                return;
            }
            inner.sample();
        }
    });
}
