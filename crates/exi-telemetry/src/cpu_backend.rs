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
    /// for the life of a guard, so a new guard starts the next interval.
    fn report(&mut self) -> Result<Vec<Report>> {
        let report = self
            .guard
            .as_ref()
            .ok_or_else(|| PyroscopeError::new("pprof-rs is not running"))?
            .report()
            .build()
            .map_err(|error| PyroscopeError::new_with_source("pprof-rs report", error))?;
        self.start()?;
        let config = BackendConfig::default();
        let data = report
            .data
            .into_iter()
            .map(|(frames, count)| (stack_trace(&config, frames), count as usize))
            .collect();
        Ok(StackBuffer::new(data).into())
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
