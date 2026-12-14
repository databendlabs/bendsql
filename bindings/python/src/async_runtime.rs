// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! `future_into_py` with an interpreter-exit guard.
//!
//! pyo3-async-runtimes delivers each result from a Tokio blocking thread that
//! attaches to Python and calls `loop.call_soon_threadsafe`. That call wakes the
//! event loop before it returns, so the main thread can leave `asyncio.run` and
//! start finalizing while the worker is still inside it. CPython < 3.14 then
//! terminates the worker with `pthread_exit` while Rust frames are live, which
//! aborts or segfaults the process after all tests have passed. See
//! <https://github.com/PyO3/pyo3-async-runtimes/issues/93>.
//!
//! An `atexit` hook runs before CPython marks the runtime as finalizing. It
//! stops new deliveries and waits for in-flight ones to return. A delivery
//! skipped after that point drops its Python references while detached, so
//! PyO3 defers the decrefs instead of touching the interpreter.

use std::{
    future::Future,
    pin::Pin,
    sync::{Condvar, Mutex},
    time::Duration,
};

use pyo3::{exceptions::PyRuntimeError, prelude::*};
use pyo3_async_runtimes::{generic, tokio as bridge, TaskLocals};
use tokio::task::{JoinError, JoinHandle};

/// Upper bound for the exit hook, so a stuck delivery cannot hang the process.
const DRAIN_TIMEOUT: Duration = Duration::from_secs(5);

struct DeliveryState {
    stopping: bool,
    active: usize,
}

static STATE: Mutex<DeliveryState> = Mutex::new(DeliveryState {
    stopping: false,
    active: 0,
});
static DRAINED: Condvar = Condvar::new();

struct Delivery;

impl Delivery {
    fn start() -> Option<Self> {
        let mut state = STATE.lock().unwrap();
        if state.stopping {
            return None;
        }
        state.active += 1;
        Some(Self)
    }
}

impl Drop for Delivery {
    fn drop(&mut self) {
        let mut state = STATE.lock().unwrap();
        state.active -= 1;
        if state.stopping && state.active == 0 {
            DRAINED.notify_all();
        }
    }
}

/// Runs `f` attached to Python under the same guard as a result delivery,
/// so a Tokio worker never attaches after the exit hook has started.
/// Returns `None` from then on.
pub(crate) fn attach_guarded<R>(f: impl for<'py> FnOnce(Python<'py>) -> R) -> Option<R> {
    let _delivery = Delivery::start()?;
    Some(Python::attach(f))
}

#[pyfunction]
fn drain_async_deliveries(py: Python<'_>) {
    // Release the GIL so pending deliveries can finish their Python calls.
    py.detach(|| {
        let mut state = STATE.lock().unwrap();
        state.stopping = true;
        let _ = DRAINED
            .wait_timeout_while(state, DRAIN_TIMEOUT, |state| state.active != 0)
            .unwrap();
    });
}

pub(crate) fn register_shutdown(py: Python<'_>) -> PyResult<()> {
    py.import("atexit")?
        .call_method1("register", (wrap_pyfunction!(drain_async_deliveries, py)?,))?;
    Ok(())
}

struct ShutdownAwareRuntime;

impl generic::Runtime for ShutdownAwareRuntime {
    type JoinError = JoinError;
    type JoinHandle = JoinHandle<()>;

    fn spawn<F>(fut: F) -> Self::JoinHandle
    where
        F: Future<Output = ()> + Send + 'static,
    {
        bridge::get_runtime().spawn(fut)
    }

    fn spawn_blocking<F>(f: F) -> Self::JoinHandle
    where
        F: FnOnce() + Send + 'static,
    {
        // pyo3-async-runtimes only uses spawn_blocking to attach to Python and
        // deliver a result, so gating it covers every completion.
        bridge::get_runtime().spawn_blocking(move || {
            if let Some(_delivery) = Delivery::start() {
                f();
            }
        })
    }
}

impl generic::ContextExt for ShutdownAwareRuntime {
    fn scope<F, R>(locals: TaskLocals, fut: F) -> Pin<Box<dyn Future<Output = R> + Send>>
    where
        F: Future<Output = R> + Send + 'static,
    {
        scoped(locals, fut)
    }

    fn get_task_locals() -> Option<TaskLocals> {
        // Not used by future_into_py_with_locals; callers below obtain locals
        // from the Tokio bridge, which reads the scope set above.
        None
    }
}

/// Keeps the output type a projection of `F`, so `F: 'static` is enough for
/// the boxed future (`ContextExt::scope` cannot require `R: 'static`).
fn scoped<F>(locals: TaskLocals, fut: F) -> Pin<Box<dyn Future<Output = F::Output> + Send>>
where
    F: Future + Send + 'static,
{
    Box::pin(bridge::scope(locals, fut))
}

/// Drop-in replacement for `pyo3_async_runtimes::tokio::future_into_py`.
pub(crate) fn future_into_py<F, T>(py: Python<'_>, fut: F) -> PyResult<Bound<'_, PyAny>>
where
    F: Future<Output = PyResult<T>> + Send + 'static,
    T: for<'py> IntoPyObject<'py> + Send + 'static,
{
    if STATE.lock().unwrap().stopping {
        return Err(PyRuntimeError::new_err(
            "databend_driver async runtime is shutting down",
        ));
    }
    generic::future_into_py_with_locals::<ShutdownAwareRuntime, _, _>(
        py,
        bridge::get_current_locals(py)?,
        fut,
    )
}
