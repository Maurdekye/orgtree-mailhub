//! Cross-target runtime, clock, timer, and cancellation seam (desktop, Android, and wasm32).

use std::future::Future;
use std::time::Duration;

use crate::error::{Error, Result};

/// Cancellation handle backed by `tokio::sync::watch`, usable identically on native and wasm32.
#[derive(Clone, Debug)]
pub struct CancelToken {
    tx: tokio::sync::watch::Sender<bool>,
}

impl Default for CancelToken {
    fn default() -> Self {
        Self::new()
    }
}

impl CancelToken {
    pub fn new() -> Self {
        let (tx, _rx) = tokio::sync::watch::channel(false);
        Self { tx }
    }

    pub fn cancel(&self) {
        self.tx.send_replace(true);
    }

    pub fn is_cancelled(&self) -> bool {
        *self.tx.borrow()
    }

    pub async fn cancelled(&self) {
        let mut rx = self.tx.subscribe();
        loop {
            if *rx.borrow_and_update() {
                return;
            }
            if rx.changed().await.is_err() {
                return;
            }
        }
    }

    /// Run `work` until it completes or this token is cancelled.
    pub async fn run<T>(&self, work: impl Future<Output = Result<T>>) -> Result<T> {
        tokio::select! {
            biased;
            _ = self.cancelled() => Err(Error::Cancelled),
            res = work => res,
        }
    }
}

#[cfg(not(target_arch = "wasm32"))]
mod platform {
    use super::*;

    pub use std::time::Instant;

    pub fn system_now() -> std::time::SystemTime {
        std::time::SystemTime::now()
    }

    pub async fn sleep(duration: Duration) {
        tokio::time::sleep(duration).await;
    }

    pub async fn timeout<F: Future>(duration: Duration, fut: F) -> std::result::Result<F::Output, ()> {
        tokio::time::timeout(duration, fut).await.map_err(|_| ())
    }

    pub fn spawn_detached<F>(fut: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(fut);
        }
    }
}

#[cfg(target_arch = "wasm32")]
mod platform {
    use super::*;
    use futures_util::future::{select, Either};

    pub use web_time::Instant;

    pub fn system_now() -> std::time::SystemTime {
        let ms = js_sys::Date::now();
        std::time::UNIX_EPOCH + Duration::from_millis(if ms.is_finite() && ms > 0.0 { ms as u64 } else { 0 })
    }

    pub async fn sleep(duration: Duration) {
        gloo_timers::future::sleep(duration).await;
    }

    pub async fn timeout<F: Future>(duration: Duration, fut: F) -> std::result::Result<F::Output, ()> {
        let sleep_fut = gloo_timers::future::sleep(duration);
        futures_util::pin_mut!(fut);
        futures_util::pin_mut!(sleep_fut);
        match select(fut, sleep_fut).await {
            Either::Left((out, _)) => Ok(out),
            Either::Right(((), _)) => Err(()),
        }
    }

    pub fn spawn_detached<F>(fut: F)
    where
        F: Future<Output = ()> + 'static,
    {
        wasm_bindgen_futures::spawn_local(fut);
    }
}

pub use platform::{sleep, spawn_detached, system_now, timeout, Instant};

/// Current wall-clock timestamp in Unix milliseconds (safe on native and wasm32).
pub fn unix_ms() -> u64 {
    system_now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis() as u64
}

/// Current wall-clock time as UTC `DateTime` without calling `chrono::Utc::now()` (wasm32-safe).
pub fn now_utc() -> chrono::DateTime<chrono::Utc> {
    chrono::DateTime::<chrono::Utc>::from(system_now())
}
