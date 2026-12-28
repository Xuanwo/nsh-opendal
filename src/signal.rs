//! Cooperative cancellation for asynchronous storage operations.
//!
//! NSH 0.11 has no API to cancel a running `Later` task from JavaScript.
//! `AbortSignal` therefore listens for the standard `abort` event and races the
//! operation future against that notification. Dropping the losing operation
//! future cancels cooperative async work; an already-sent backend request may
//! still complete on the service.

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
    wakers: Mutex<Vec<Waker>>,
}

impl CancelState {
    fn is_aborted(&self) -> bool {
        self.aborted.load(Ordering::Acquire)
    }

    fn abort(&self) {
        if !self.aborted.swap(true, Ordering::AcqRel) {
            let wakers =
                std::mem::take(&mut *self.wakers.lock().unwrap_or_else(|err| err.into_inner()));
            for waker in wakers {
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
        let mut wakers = self.0.wakers.lock().unwrap_or_else(|err| err.into_inner());
        if self.0.is_aborted() {
            return Poll::Ready(());
        }
        if !wakers.iter().any(|waker| waker.will_wake(cx.waker())) {
            wakers.push(cx.waker().clone());
        }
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
/// not roll back a request already accepted by a remote service.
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
        if let Poll::Ready(result) = work.as_mut().poll(cx) {
            signal.detach();
            return Poll::Ready(result);
        }
        if wait.as_mut().poll(cx).is_ready() {
            signal.detach();
            return Poll::Ready(Err(aborted()));
        }
        Poll::Pending
    })
    .await
}
