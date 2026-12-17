//! Serial Product peer callback owner, moved from private phone gateway calls.
use super::Sdk;
use std::{
    ffi::c_void,
    io::{self, ErrorKind},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    thread::{self, JoinHandle},
    time::Duration,
};

impl Clock {
    /// Create a callback clock using the same monotonic source as the lease.
    pub fn new(sdk: Sdk) -> Self {
        Self {
            sdk,
            attached: AtomicBool::new(false),
            stop: AtomicBool::new(false),
            deadline: AtomicU64::new(u64::MAX),
        }
    }

    /// Wake within this many nanoseconds. A maximum value clears the deadline.
    pub fn set_deadline(&self, after: u64) {
        self.deadline
            .store(self.sdk.now_ns().saturating_add(after), Ordering::Release);
    }

    /// Start one callback owner. It can immediately reenter host operations.
    ///
    /// # Safety
    ///
    /// The callback and context must remain valid on a dedicated worker
    /// through registration drop. Stop and join off that worker before
    /// releasing the context. Hold no peer borrow or lock during attach.
    pub unsafe fn attach(
        self: &Arc<Self>,
        step: unsafe extern "C" fn(*mut c_void) -> i32,
        context: *mut c_void,
    ) -> io::Result<Registration> {
        if self.attached.swap(true, Ordering::AcqRel) {
            return Err(ErrorKind::AlreadyExists.into());
        }
        let clock = Arc::clone(self);
        let address = context as usize;
        let task = thread::Builder::new()
            .name("peer-pcm".into())
            .spawn(move || {
                // SAFETY: the station token guards this serial callback until join.
                while !clock.stop.load(Ordering::Acquire)
                    && unsafe { step(address as *mut c_void) } == 0
                {
                    let wait = clock
                        .deadline
                        .swap(u64::MAX, Ordering::AcqRel)
                        .saturating_sub(clock.sdk.now_ns());
                    thread::park_timeout(Duration::from_nanos(wait.min(2_000_000)));
                }
            })?;
        Ok(Registration {
            clock: Arc::clone(self),
            task: Some(task),
        })
    }
}

/// Monotonic deadline and stop fence for one serialized callback.
pub struct Clock {
    sdk: Sdk,
    attached: AtomicBool,
    stop: AtomicBool,
    deadline: AtomicU64,
}

/// The only right to run the callback. Drop off the callback to join it.
pub struct Registration {
    clock: Arc<Clock>,
    task: Option<JoinHandle<()>>,
}
impl Registration {
    /// Notify the serial owner without taking a peer borrow or lock.
    pub fn wake(&self) {
        self.task
            .as_ref()
            .expect("token owns callback until drop")
            .thread()
            .unpark();
    }
    /// Request quiescence without blocking, including from the step itself.
    pub fn stop(&self) {
        self.clock.stop.store(true, Ordering::Release);
        self.wake()
    }
}
impl Drop for Registration {
    fn drop(&mut self) {
        self.stop();
        let _ = self.task.take().expect("unique callback token").join();
    }
}
