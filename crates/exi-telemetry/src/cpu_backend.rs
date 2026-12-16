//! Pyroscope's CPU backend on pprof-rs.
//!
//! pprof-rs samples in a SIGPROF handler that can interrupt a thread inside
//! `malloc`. The handler only tries the profiler lock, skipping the sample
//! when the report thread holds it, and releases it with one atomic store, so
//! it never blocks and never allocates. That holds because pprof-rs's lock is
//! a spin lock: releasing a parking lock wakes the waiting report thread, and
//! the first wake allocates the parking table while the interrupted `malloc`
//! holds the allocator lock.

use std::ffi::OsStr;
use std::fmt;

use pprof::{Frames, ProfilerGuard, ProfilerGuardBuilder, Symbol};
use pyroscope::backend::{
    Backend, BackendConfig, BackendImpl, BackendUninitialized, Report, Rule, StackBuffer,
    StackFrame, StackTrace,
};
use pyroscope::error::{PyroscopeError, Result};

pub fn backend(sample_rate: u32) -> BackendImpl<BackendUninitialized> {
    BackendImpl::new(
        Box::new(Pprof {
            sample_rate,
            guard: None,
        }),
        None,
    )
}

struct Pprof {
    sample_rate: u32,
    guard: Option<ProfilerGuard<'static>>,
}

impl Pprof {
    fn start(&mut self) -> Result<()> {
        // pprof-rs runs one profiler per process: the previous guard stops
        // before the next starts.
        self.guard = None;
        let guard = ProfilerGuardBuilder::default()
            .frequency(self.sample_rate as i32)
            .build()
            .map_err(|error| PyroscopeError::new_with_source("pprof-rs start", error))?;
        self.guard = Some(guard);
        Ok(())
    }
}

impl fmt::Debug for Pprof {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("Pprof")
    }
}

impl Backend for Pprof {
    fn spy_name(&self) -> Result<String> {
        Ok("pyroscope-rs".to_owned())
    }

    fn spy_extension(&self) -> Result<Option<String>> {
        Ok(Some("cpu".to_owned()))
    }

    fn sample_rate(&self) -> Result<u32> {
        Ok(self.sample_rate)
    }

    fn initialize(&mut self) -> Result<()> {
        self.start()
    }

    fn shutdown(self: Box<Self>) -> Result<()> {
        Ok(())
    }

    /// Return the samples since the last report. pprof-rs keeps its samples
    /// for the life of a guard, so a new guard starts the next interval. The
    /// raw stacks are copied under the profiler's lock and symbolized after
    /// the next guard starts, since the handler skips every sample while the
    /// lock is held.
    fn report(&mut self) -> Result<Vec<Report>> {
        let samples = self
            .guard
            .as_ref()
            .ok_or_else(|| PyroscopeError::new("pprof-rs is not running"))?
            .report()
            .build_unresolved()
            .map_err(|error| PyroscopeError::new_with_source("pprof-rs report", error))?;
        self.start()?;
        let config = BackendConfig::default();
        let mut buffer = StackBuffer::default();
        // A trace carries no thread, so one stack sampled on several threads
        // is one trace with their summed count.
        for (frames, count) in samples.data {
            let trace = stack_trace(&config, Frames::from(frames));
            buffer.record_with_count(trace, count as usize)?;
        }
        Ok(buffer.into())
    }

    fn add_rule(&self, _rule: Rule) -> Result<()> {
        Err(PyroscopeError::new("pprof-rs backend takes no tags"))
    }

    fn remove_rule(&self, _rule: Rule) -> Result<()> {
        Err(PyroscopeError::new("pprof-rs backend takes no tags"))
    }

    fn set_config(&self, _config: BackendConfig) {}

    fn get_config(&self) -> Result<BackendConfig> {
        Ok(BackendConfig::default())
    }
}

fn stack_trace(config: &BackendConfig, frames: Frames) -> StackTrace {
    let frames = frames
        .frames
        .into_iter()
        .flatten()
        .map(stack_frame)
        .collect();
    StackTrace::new(config, None, None, None, frames)
}

fn stack_frame(symbol: Symbol) -> StackFrame {
    let name = symbol.name();
    let path = symbol.filename.unwrap_or_default();
    let file = path
        .file_name()
        .and_then(OsStr::to_str)
        .unwrap_or_default()
        .to_owned();
    StackFrame::new(None, Some(name), Some(file), None, None, symbol.lineno)
}

#[cfg(all(test, target_os = "macos"))]
mod tests {
    use super::*;
    use std::hint::black_box;
    use std::time::{Duration, Instant};

    #[inline(never)]
    fn sampled_leaf_work(mut acc: u64) -> u64 {
        for _ in 0..50_000 {
            acc = acc.wrapping_mul(6364136223846793005).wrapping_add(1);
            black_box(acc);
        }
        black_box(acc)
    }

    #[inline(never)]
    fn sampled_caller_work(duration: Duration) -> u64 {
        let start = Instant::now();
        let mut acc = 1_u64;
        while start.elapsed() < duration {
            acc = black_box(sampled_leaf_work(acc));
        }
        black_box(acc)
    }

    // Rule: macOS frame-pointer CPU profiling captures the interrupted
    // instruction pointer as the innermost frame rather than skipping the leaf
    // function.
    // Module/interface: `pprof` frame-pointer unwinder via `ProfilerGuardBuilder`.
    #[test]
    fn macos_frame_pointer_profile_captures_interrupted_leaf_frame() {
        // A build host busy compiling beside the unit tier can leave one
        // window without a qualifying sample, so the proof takes successive
        // windows and stops at the first that shows the interrupted leaf. An
        // unwinder that skips the leaf shows it in no window, so the proof
        // still fails once every window has passed without it.
        let mut saw_leaf_at_innermost = false;
        let mut total_samples = 0_isize;
        for _ in 0..4 {
            let guard = ProfilerGuardBuilder::default()
                .frequency(999)
                .build()
                .expect("profiler guard starts");
            let _ = sampled_caller_work(Duration::from_millis(250));
            let report = guard.report().build().expect("profile report builds");
            for (frames, count) in &report.data {
                total_samples += *count;
                let names: Vec<String> = frames.frames.iter().flatten().map(Symbol::name).collect();
                if names
                    .first()
                    .is_some_and(|n| n.contains("sampled_leaf_work"))
                    && names.iter().any(|n| n.contains("sampled_caller_work"))
                {
                    saw_leaf_at_innermost = true;
                }
            }
            if saw_leaf_at_innermost {
                break;
            }
        }
        assert!(total_samples > 0, "expected at least one CPU sample");
        assert!(
            saw_leaf_at_innermost,
            "expected sampled_leaf_work at frame 0 with sampled_caller_work in the call stack"
        );
    }
}
