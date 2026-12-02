use std::ffi::OsString;
use std::path::PathBuf;
use thiserror::Error;

#[derive(Debug, Error, PartialEq, Eq)]
pub enum ExiCliError {
    #[error("EXI received an unsupported process argument")]
    InvalidArguments,
    #[error("--controlled-origin requires one path and may be supplied only once")]
    InvalidControlledOrigin,
    #[error("--succession-plan requires one path and may be supplied only once")]
    InvalidRolloutHandshakePlan,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExiCliFlags {
    pub controlled_origin: Option<PathBuf>,
    /// A successor's plan naming the EXI it replaces; an absent file is an
    /// ordinary start.
    pub rollout_handshake_plan: Option<PathBuf>,
}

pub fn parse_process_arguments<I>(arguments: I) -> Result<ExiCliFlags, ExiCliError>
where
    I: IntoIterator<Item = OsString>,
{
    let mut flags = ExiCliFlags::default();
    let mut iter = arguments.into_iter().peekable();
    while let Some(arg) = iter.next() {
        let arg = arg
            .into_string()
            .map_err(|_| ExiCliError::InvalidArguments)?;
        match arg.as_str() {
            "--controlled-origin" => {
                if flags.controlled_origin.is_some() {
                    return Err(ExiCliError::InvalidControlledOrigin);
                }
                let path = iter.next().ok_or(ExiCliError::InvalidControlledOrigin)?;
                flags.controlled_origin = Some(PathBuf::from(path));
            }
            "--succession-plan" => {
                if flags.rollout_handshake_plan.is_some() {
                    return Err(ExiCliError::InvalidRolloutHandshakePlan);
                }
                let path = iter
                    .next()
                    .ok_or(ExiCliError::InvalidRolloutHandshakePlan)?;
                flags.rollout_handshake_plan = Some(PathBuf::from(path));
            }
            _ => return Err(ExiCliError::InvalidArguments),
        }
    }
    Ok(flags)
}
