//! Cooperative cancellation for asynchronous storage operations.
//!
//! NSH 0.11 has no API to cancel a running `Later` task from JavaScript.
//! `AbortSignal` therefore listens for the standard `abort` event and races the
//! operation future against that notification. Dropping the losing operation
//! future cancels cooperative async work; an already-started blocking `fs`
//! operation, remote request, or multipart copy/upload may still progress or
//! leave remote state without rollback.

use std::{
    future::{Future, poll_fn},
    pin::pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    task::{Context, Poll, Waker},
};

use nsh_core::element::{
    Arg, Callback, JsError, JsHost, JsIn, JsOwned, JsValue, PropError, TsTypes,
};

#[derive(Default)]
struct CancelState {
    aborted: AtomicBool,
    // Each AbortSignal drives one operation future and therefore has a single
    // `Aborted` waiter. NSH creates a new waker on every poll, so retain only
    // the latest waker instead of accumulating stale ones.
    waker: Mutex<Option<Waker>>,
}

impl CancelState {
    fn is_aborted(&self) -> bool {
        self.aborted.load(Ordering::Acquire)
    }

    fn abort(&self) {
        if !self.aborted.swap(true, Ordering::AcqRel) {
            let waker = self
                .waker
                .lock()
                .unwrap_or_else(|err| err.into_inner())
                .take();
            // Wake while holding no lock.
            if let Some(waker) = waker {
                waker.wake();
            }
        }
    }
}

struct Aborted(Arc<CancelState>);

impl Future for Aborted {
    type Output = ();

    fn poll(self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        if self.0.is_aborted() {
            return Poll::Ready(());
        }
        let replaced = {
            let mut waker = self.0.waker.lock().unwrap_or_else(|err| err.into_inner());
            if self.0.is_aborted() {
                return Poll::Ready(());
            }
            if waker
                .as_ref()
                .is_some_and(|current| current.will_wake(cx.waker()))
            {
                return Poll::Pending;
            }
            waker.replace(cx.waker().clone())
        };
        // Dropping the previous waker outside the lock is safe for wakers
        // whose drop re-enters cancellation state.
        drop(replaced);
        Poll::Pending
    }
}

/// A JS `AbortSignal` listened to through public NSH 0.11 APIs.
///
/// The bound `removeEventListener` callback is converted before the abort
/// listener is installed, so setup failures reject without subscribing. Once
/// the operation finishes or is dropped, the wrapper posts that callback to
/// remove its listener on the next JS turn.
pub(crate) struct AbortSignal {
    state: Arc<CancelState>,
    detach: Option<Callback<(), ()>>,
}

impl AbortSignal {
    pub(crate) fn is_aborted(&self) -> bool {
        self.state.is_aborted()
    }

    fn wait(&self) -> Aborted {
        Aborted(self.state.clone())
    }

    fn detach(&mut self) {
        if let Some(detach) = self.detach.take() {
            detach.post(());
        }
    }
}

impl Drop for AbortSignal {
    fn drop(&mut self) {
        self.detach();
    }
}

impl JsValue for AbortSignal {
    fn ts_type(_types: &mut TsTypes) -> String {
        "AbortSignal".into()
    }

    fn from_js(value: JsIn<'_>) -> Result<Self, PropError> {
        let aborted = value.field("aborted")?;
        let Some(aborted) = aborted.get().as_bool() else {
            return Err(value.expected("an AbortSignal"));
        };
        let state = Arc::new(CancelState::default());
        if aborted {
            state.abort();
            return Ok(Self {
                state,
                detach: None,
            });
        }

        let host = value.host();
        let listener = {
            let state = state.clone();
            host.new_function(Box::new(move || state.abort()))
        };
        let listener = JsOwned::new(host, listener?);
        let event = JsOwned::new(host, host.new_string("abort")?);
        let options = JsOwned::new(host, host.new_object()?);
        host.set_field(options.get().raw(), "once", host.new_bool(true))?;

        // Prepare the removal callback before subscribing: if
        // removeEventListener or bind is unusable, fail with zero listener
        // additions and no work started.
        let remove = value.field("removeEventListener")?;
        let bound = remove
            .get()
            .invoke("bind", &[value, event.get(), listener.get()])?;
        let detach = <Callback<(), ()> as Arg>::from_js(bound.get())?;

        if let Err(err) = value.invoke(
            "addEventListener",
            &[event.get(), listener.get(), options.get()],
        ) {
            if value.field("addEventListener")?.get().is_nullish() {
                return Err(value.expected("an AbortSignal"));
            }
            // A custom addEventListener can register the listener and then
            // throw. Use the prepared removal callback so the failed setup
            // does not retain a listener.
            detach.post(());
            return Err(err);
        }

        Ok(Self {
            state,
            detach: Some(detach),
        })
    }

    fn to_js<'a>(&self, _host: &'a dyn JsHost) -> Result<JsOwned<'a>, PropError> {
        Err(PropError("an AbortSignal does not cross back to JS".into()))
    }
}

/// The error returned when a caller aborts a storage operation.
pub(crate) fn aborted() -> JsError {
    JsError::Error("the operation was aborted".into())
        .with("name", "AbortError")
        .with_code("ABORT_ERR")
}

/// Runs `work` cooperatively until it completes or `signal` aborts.
///
/// Dropping the operation future on abort drops pending OpenDAL work. It does
/// not stop already-started blocking `fs` work or roll back a request or
/// multipart copy/upload already accepted by a remote service.
pub(crate) async fn with_signal<T, F>(
    mut signal: Option<AbortSignal>,
    work: F,
) -> Result<T, JsError>
where
    F: Future<Output = Result<T, JsError>>,
{
    let Some(signal) = signal.as_mut() else {
        return work.await;
    };
    if signal.is_aborted() {
        signal.detach();
        return Err(aborted());
    }

    let mut work = pin!(work);
    let mut wait = pin!(signal.wait());
    poll_fn(|cx| {
        // Poll cancellation first on every wake: when the abort listener and
        // the work future become ready together, the operation must not make
        // post-abort progress. Polling the wait future also registers its waker
        // before the work future sinks a pending poll.
        if wait.as_mut().poll(cx).is_ready() || signal.is_aborted() {
            signal.detach();
            return Poll::Ready(Err(aborted()));
        }
        match work.as_mut().poll(cx) {
            Poll::Ready(_) if signal.is_aborted() => {
                signal.detach();
                Poll::Ready(Err(aborted()))
            }
            Poll::Ready(result) => {
                signal.detach();
                Poll::Ready(result)
            }
            Poll::Pending => Poll::Pending,
        }
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::atomic::AtomicUsize;
    use std::task::Wake;

    #[derive(Default)]
    struct TrackingWake(AtomicUsize);

    impl Wake for TrackingWake {
        fn wake(self: Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    struct ReentryWake {
        state: Arc<CancelState>,
        woken: AtomicUsize,
        lock_free: AtomicBool,
    }

    impl ReentryWake {
        fn note(&self) {
            self.woken.fetch_add(1, Ordering::SeqCst);
            self.lock_free
                .store(self.state.waker.try_lock().is_ok(), Ordering::SeqCst);
        }
    }

    impl Wake for ReentryWake {
        fn wake(self: Arc<Self>) {
            self.note();
        }

        fn wake_by_ref(self: &Arc<Self>) {
            self.note();
        }
    }

    #[derive(Default)]
    struct WorkState {
        started: AtomicBool,
        ready: AtomicBool,
        progressed: AtomicBool,
        wrote: AtomicBool,
    }

    struct StepWork {
        state: Arc<WorkState>,
    }

    impl Future for StepWork {
        type Output = Result<&'static str, JsError>;

        fn poll(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<Self::Output> {
            let state = &self.state;
            if !state.started.swap(true, Ordering::SeqCst) {
                return Poll::Pending;
            }
            if state.ready.load(Ordering::SeqCst) {
                state.progressed.store(true, Ordering::SeqCst);
                state.wrote.store(true, Ordering::SeqCst);
                Poll::Ready(Ok("completed"))
            } else {
                Poll::Pending
            }
        }
    }

    #[test]
    fn abort_wins_over_work_that_becomes_ready_after_first_poll() {
        let cancel = Arc::new(CancelState::default());
        let signal = AbortSignal {
            state: cancel.clone(),
            detach: None,
        };
        let work = Arc::new(WorkState::default());
        let mut future = pin!(with_signal(
            Some(signal),
            StepWork {
                state: work.clone()
            }
        ));
        let wake = Arc::new(TrackingWake::default());
        let waker = Waker::from(wake.clone());
        let mut cx = Context::from_waker(&waker);

        assert!(future.as_mut().poll(&mut cx).is_pending());
        assert!(work.started.load(Ordering::SeqCst));
        assert!(!work.progressed.load(Ordering::SeqCst));

        cancel.abort();
        assert_eq!(
            wake.0.load(Ordering::SeqCst),
            1,
            "abort must wake the waker registered by the first poll"
        );
        work.ready.store(true, Ordering::SeqCst);

        let result = future.as_mut().poll(&mut cx);
        match result {
            Poll::Ready(Err(err)) => assert_eq!(err.code(), Some("ABORT_ERR")),
            other => panic!("expected ABORT_ERR, got {other:?}"),
        }
        assert!(
            !work.progressed.load(Ordering::SeqCst),
            "work must not advance after abort"
        );
        assert!(!work.wrote.load(Ordering::SeqCst));
    }

    #[test]
    fn pre_aborted_signal_does_not_poll_work() {
        let cancel = Arc::new(CancelState::default());
        cancel.abort();
        let signal = AbortSignal {
            state: cancel,
            detach: None,
        };
        let work = Arc::new(WorkState::default());
        work.ready.store(true, Ordering::SeqCst);
        let mut future = pin!(with_signal(
            Some(signal),
            StepWork {
                state: work.clone()
            }
        ));
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(Err(err)) => assert_eq!(err.code(), Some("ABORT_ERR")),
            other => panic!("expected ABORT_ERR, got {other:?}"),
        }
        assert!(!work.started.load(Ordering::SeqCst));
        assert!(!work.progressed.load(Ordering::SeqCst));
    }

    #[test]
    fn ready_work_completes_without_abort() {
        let signal = AbortSignal {
            state: Arc::new(CancelState::default()),
            detach: None,
        };
        let work = Arc::new(WorkState::default());
        work.started.store(true, Ordering::SeqCst);
        work.ready.store(true, Ordering::SeqCst);
        let mut future = pin!(with_signal(
            Some(signal),
            StepWork {
                state: work.clone()
            }
        ));
        let waker = Waker::noop();
        let mut cx = Context::from_waker(waker);
        match future.as_mut().poll(&mut cx) {
            Poll::Ready(Ok("completed")) => {}
            other => panic!("expected completion, got {other:?}"),
        }
        assert!(work.started.load(Ordering::SeqCst));
        assert!(work.progressed.load(Ordering::SeqCst));
        assert!(work.wrote.load(Ordering::SeqCst));
    }

    #[test]
    fn distinct_wakers_replace_previous_and_wake_outside_lock() {
        let state = Arc::new(CancelState::default());
        let signal = AbortSignal {
            state: state.clone(),
            detach: None,
        };
        let mut wait = pin!(signal.wait());
        let old = Arc::new(TrackingWake::default());
        let latest = Arc::new(ReentryWake {
            state: state.clone(),
            woken: AtomicUsize::new(0),
            lock_free: AtomicBool::new(false),
        });
        let old_waker = Waker::from(old.clone());
        let latest_waker = Waker::from(latest.clone());
        let mut old_cx = Context::from_waker(&old_waker);
        let mut latest_cx = Context::from_waker(&latest_waker);

        assert!(wait.as_mut().poll(&mut old_cx).is_pending());
        assert!(wait.as_mut().poll(&mut latest_cx).is_pending());
        state.abort();
        assert_eq!(
            old.0.load(Ordering::SeqCst),
            0,
            "replaced distinct waker must not be woken"
        );
        assert_eq!(latest.woken.load(Ordering::SeqCst), 1);
        assert!(
            latest.lock_free.load(Ordering::SeqCst),
            "abort must wake outside the state lock"
        );
    }

    #[test]
    fn cancellation_uses_latest_waker_across_polls() {
        let cancel = Arc::new(CancelState::default());
        let signal = AbortSignal {
            state: cancel.clone(),
            detach: None,
        };
        let work = Arc::new(WorkState::default());
        let mut future = pin!(with_signal(
            Some(signal),
            StepWork {
                state: work.clone()
            }
        ));
        let first = Arc::new(TrackingWake::default());
        let second = Arc::new(ReentryWake {
            state: cancel.clone(),
            woken: AtomicUsize::new(0),
            lock_free: AtomicBool::new(false),
        });
        let first_waker = Waker::from(first.clone());
        let second_waker = Waker::from(second.clone());
        let mut first_cx = Context::from_waker(&first_waker);
        let mut second_cx = Context::from_waker(&second_waker);

        assert!(future.as_mut().poll(&mut first_cx).is_pending());
        assert!(future.as_mut().poll(&mut second_cx).is_pending());
        cancel.abort();
        assert_eq!(first.0.load(Ordering::SeqCst), 0);
        assert_eq!(second.woken.load(Ordering::SeqCst), 1);
        assert!(second.lock_free.load(Ordering::SeqCst));

        work.ready.store(true, Ordering::SeqCst);
        match future.as_mut().poll(&mut second_cx) {
            Poll::Ready(Err(err)) => assert_eq!(err.code(), Some("ABORT_ERR")),
            other => panic!("expected ABORT_ERR, got {other:?}"),
        }
        assert!(!work.progressed.load(Ordering::SeqCst));
        assert!(!work.wrote.load(Ordering::SeqCst));
    }
}
