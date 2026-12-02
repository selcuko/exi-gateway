//! Typed configuration owned by the venue that reads it.

use std::any::Any;
use std::fmt::Debug;
use std::sync::Arc;

use thiserror::Error;

#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
pub enum VenueSettingsError {
    #[error("credential reference is invalid")]
    InvalidCredentialBundle,
    #[error("venue configuration does not contain {expected}")]
    WrongSettings { expected: &'static str },
}

trait SettingsValue: Debug + Send + Sync {
    fn as_any(&self) -> &dyn Any;
    fn same(&self, other: &dyn SettingsValue) -> bool;
}

impl<T: Debug + Eq + Send + Sync + 'static> SettingsValue for T {
    fn as_any(&self) -> &dyn Any {
        self
    }
    fn same(&self, other: &dyn SettingsValue) -> bool {
        other.as_any().downcast_ref::<T>() == Some(self)
    }
}

#[derive(Debug, Clone)]
pub struct VenueSettings(Arc<dyn SettingsValue>);

impl VenueSettings {
    pub fn new<T: Debug + Eq + Send + Sync + 'static>(value: T) -> Self {
        Self(Arc::new(value))
    }

    pub fn require<T: 'static>(&self) -> Result<&T, VenueSettingsError> {
        self.0
            .as_any()
            .downcast_ref::<T>()
            .ok_or(VenueSettingsError::WrongSettings {
                expected: std::any::type_name::<T>(),
            })
    }
}

impl PartialEq for VenueSettings {
    fn eq(&self, other: &Self) -> bool {
        self.0.same(other.0.as_ref())
    }
}
impl Eq for VenueSettings {}
