use std::collections::HashSet;
use std::sync::{Arc, Mutex};

/// Checks whether a local OS process ID is still alive.
pub trait ProcessProbe: Send + Sync + 'static {
    fn is_pid_alive(&self, pid: u32) -> bool;
}

/// Production Unix probe using `libc::kill(pid, 0)`.
#[derive(Debug, Default, Clone, Copy)]
pub struct UnixProcessProbe;

impl ProcessProbe for UnixProcessProbe {
    fn is_pid_alive(&self, pid: u32) -> bool {
        if pid == 0 || pid > i32::MAX as u32 {
            return false;
        }
        #[cfg(unix)]
        {
            // SAFETY: signal 0 performs only a kernel process existence/permission check.
            let rc = unsafe { libc::kill(pid as libc::pid_t, 0) };
            if rc == 0 {
                return true;
            }
            let errno = std::io::Error::last_os_error().raw_os_error();
            errno == Some(libc::EPERM)
        }
        #[cfg(not(unix))]
        {
            let _ = pid;
            true
        }
    }
}

/// Deterministic test double backed by an in-memory set of alive PIDs.
#[derive(Debug, Default, Clone)]
pub struct FakeProcessProbe {
    alive: Arc<Mutex<HashSet<u32>>>,
}

impl FakeProcessProbe {
    pub fn new(alive_pids: impl IntoIterator<Item = u32>) -> Self {
        Self {
            alive: Arc::new(Mutex::new(alive_pids.into_iter().collect())),
        }
    }

    pub fn mark_alive(&self, pid: u32) {
        self.alive
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .insert(pid);
    }

    pub fn mark_dead(&self, pid: u32) {
        self.alive
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .remove(&pid);
    }
}

impl ProcessProbe for FakeProcessProbe {
    fn is_pid_alive(&self, pid: u32) -> bool {
        self.alive
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .contains(&pid)
    }
}
