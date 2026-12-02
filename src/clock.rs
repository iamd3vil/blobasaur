//! The wall clock that expiry decisions read.
//!
//! Every expiry check and every new expiry reads the time here, not from
//! `chrono::Utc::now()` directly. Trace validation (the `trace-validation`
//! feature) replaces it with a manual clock, so a trace can record each tick
//! as one step of the model in `specs/AsyncWrite.tla`.

use chrono::{DateTime, Utc};

/// The current time.
pub fn now() -> DateTime<Utc> {
    #[cfg(feature = "trace-validation")]
    if let Some(secs) = crate::trace::manual_now() {
        return DateTime::from_timestamp(secs, 0).expect("manual clock is in range");
    }
    Utc::now()
}

/// The current time as a Unix timestamp in whole seconds.
pub fn now_secs() -> i64 {
    now().timestamp()
}
