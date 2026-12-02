use crate::market_stream::validate_feed_demands;
use crate::v1;
use crate::validation::{known_nonzero_enum, require_trimmed};
use crate::{ContractValidationError, ValidateContract};

impl ValidateContract for v1::MarketStreamRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        require_trimmed("market_stream_request.consumer", &self.consumer)?;
        known_nonzero_enum::<v1::DemandClass>(
            "market_stream_request.demand_class",
            self.demand_class,
        )?;
        validate_feed_demands("market_stream_request.feeds", &self.feeds)
    }
}
