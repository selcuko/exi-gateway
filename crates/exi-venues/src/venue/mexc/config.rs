use thiserror::Error;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MexcFuturesOpenType {
    Isolated,
    Cross,
}

impl MexcFuturesOpenType {
    #[must_use]
    pub const fn venue_code(self) -> u8 {
        match self {
            Self::Isolated => 1,
            Self::Cross => 2,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct MexcFuturesOrderSettings {
    open_type: MexcFuturesOpenType,
    leverage: Option<u32>,
}

impl MexcFuturesOrderSettings {
    pub fn new(
        open_type: MexcFuturesOpenType,
        leverage: Option<u32>,
    ) -> Result<Self, MexcFuturesOrderSettingsError> {
        if leverage == Some(0) {
            return Err(MexcFuturesOrderSettingsError);
        }
        if open_type == MexcFuturesOpenType::Isolated && leverage.is_none() {
            return Err(MexcFuturesOrderSettingsError);
        }
        Ok(Self {
            open_type,
            leverage,
        })
    }

    #[must_use]
    pub const fn open_type(self) -> MexcFuturesOpenType {
        self.open_type
    }

    #[must_use]
    pub const fn leverage(self) -> Option<u32> {
        self.leverage
    }
}

#[derive(Debug, Error, Clone, Copy, PartialEq, Eq)]
#[error("credential reference is invalid")]
pub struct MexcFuturesOrderSettingsError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Settings {
    pub futures_order: MexcFuturesOrderSettings,
}

impl Settings {
    pub fn bootstrap() -> Self {
        Self {
            futures_order: MexcFuturesOrderSettings::new(MexcFuturesOpenType::Cross, None)
                .expect("default futures order settings are valid"),
        }
    }
}
