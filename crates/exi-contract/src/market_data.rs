use crate::v1;
use crate::validation::{
    known_nonzero_enum, require_trimmed, validate_positive_duration,
    validate_required_timestamp_kind, validate_source_timestamp,
};
use crate::{ContractValidationError, ValidateContract};

/// Return the declared family for one generated normalized payload variant.
#[must_use]
pub fn payload_family(payload: &v1::NormalizedEventPayload) -> Option<v1::EventFamily> {
    use v1::normalized_event_payload::Payload;

    match &payload.payload {
        Some(Payload::Trade(_)) => Some(v1::EventFamily::Trade),
        Some(Payload::Bbo(_)) => Some(v1::EventFamily::Bbo),
        Some(Payload::DepthDelta(_)) => Some(v1::EventFamily::DepthDelta),
        Some(Payload::DepthSnapshot(_)) => Some(v1::EventFamily::DepthSnapshot),
        Some(Payload::MarkPrice(_)) => Some(v1::EventFamily::MarkPrice),
        Some(Payload::IndexPrice(_)) => Some(v1::EventFamily::IndexPrice),
        Some(Payload::FundingRate(_)) => Some(v1::EventFamily::FundingRate),
        Some(Payload::OpenInterest(_)) => Some(v1::EventFamily::OpenInterest),
        Some(Payload::Liquidation(_)) => Some(v1::EventFamily::Liquidation),
        Some(Payload::TakerVolume(_)) => Some(v1::EventFamily::TakerVolume),
        Some(Payload::LongShortRatio(_)) => Some(v1::EventFamily::LongShortRatio),
        Some(Payload::TickerStats(_)) => Some(v1::EventFamily::TickerStats),
        Some(Payload::OiHistory(_)) => Some(v1::EventFamily::OiHistory),
        Some(Payload::TopTraderRatio(_)) => Some(v1::EventFamily::TopTraderRatio),
        Some(Payload::Kline(_)) => Some(v1::EventFamily::Kline),
        None => None,
    }
}

impl ValidateContract for v1::FeedParameters {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if self.depth_levels == Some(0) {
            return Err(ContractValidationError::InvalidValue {
                field: "feed_parameters.depth_levels",
            });
        }
        if let Some(extent) = self.depth_extent {
            known_nonzero_enum::<v1::DepthExtent>("feed_parameters.depth_extent", extent)?;
            if self.depth_levels.is_some() {
                return Err(ContractValidationError::InvalidValue {
                    field: "feed_parameters.depth_extent",
                });
            }
        }
        if let Some(interval) = &self.interval {
            require_trimmed("feed_parameters.interval", interval)?;
        }
        validate_positive_duration(
            "feed_parameters.aggregation_cadence",
            self.aggregation_cadence.as_ref(),
        )?;
        validate_positive_duration(
            "feed_parameters.snapshot_cadence",
            self.snapshot_cadence.as_ref(),
        )
    }
}

impl ValidateContract for v1::FeedKey {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.instrument
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "feed_key.instrument",
            })?
            .validate_contract()?;
        let family = known_nonzero_enum::<v1::EventFamily>("feed_key.family", self.family)?;
        let parameters = self
            .parameters
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "feed_key.parameters",
            })?;
        parameters.validate_contract()?;

        let depth_parameter_required = matches!(
            family,
            v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot
        );
        if depth_parameter_required
            != (parameters.depth_levels.is_some() || parameters.depth_extent.is_some())
        {
            return Err(ContractValidationError::InvalidValue {
                field: "feed_key.parameters.depth_levels",
            });
        }
        let interval_required = matches!(
            family,
            v1::EventFamily::TakerVolume
                | v1::EventFamily::LongShortRatio
                | v1::EventFamily::OiHistory
                | v1::EventFamily::TopTraderRatio
                | v1::EventFamily::Kline
        );
        if interval_required != parameters.interval.is_some() {
            return Err(ContractValidationError::InvalidValue {
                field: "feed_key.parameters.interval",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::DepthLevel {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_decimal("depth_level.price", self.price.as_ref())?;
        required_decimal("depth_level.quantity", self.quantity.as_ref())
    }
}

impl ValidateContract for v1::FundingRatePayload {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_decimal("funding_rate.rate", self.rate.as_ref())?;
        optional_decimal(self.predicted_rate.as_ref())?;
        optional_timestamp(self.funding_time.as_ref())
    }
}

impl ValidateContract for v1::OpenInterestPayload {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_decimal("open_interest.open_interest", self.open_interest.as_ref())?;
        optional_decimal(self.open_interest_quote.as_ref())?;
        optional_decimal(self.open_interest_usd.as_ref())
    }
}

impl ValidateContract for v1::KlinePayload {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        require_trimmed("kline.interval", &self.interval)?;
        required_decimal("kline.open", self.open.as_ref())?;
        required_decimal("kline.high", self.high.as_ref())?;
        required_decimal("kline.low", self.low.as_ref())?;
        required_decimal("kline.close", self.close.as_ref())?;
        required_decimal("kline.volume", self.volume.as_ref())?;
        optional_decimal(self.quote_volume.as_ref())?;
        let open_time = required_source_event_time("kline.open_time", self.open_time.as_ref())?;
        let close_time = required_close_time("kline.close_time", self.close_time.as_ref())?;
        if open_time >= close_time {
            return Err(ContractValidationError::InvalidValue {
                field: "kline.time_range",
            });
        }
        Ok(())
    }
}

impl ValidateContract for v1::NormalizedEventPayload {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::normalized_event_payload::Payload;

        let payload = self
            .payload
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "normalized_event_payload.payload",
            })?;
        match payload {
            Payload::Trade(value) => {
                required_decimal("trade.price", value.price.as_ref())?;
                required_decimal("trade.quantity", value.quantity.as_ref())?;
                validate_trade_side("trade.side", value.side)?;
                if let Some(trade_id) = &value.trade_id {
                    require_trimmed("trade.trade_id", trade_id)?;
                }
                Ok(())
            }
            Payload::Bbo(value) => {
                required_decimal("bbo.bid_price", value.bid_price.as_ref())?;
                required_decimal("bbo.bid_quantity", value.bid_quantity.as_ref())?;
                required_decimal("bbo.ask_price", value.ask_price.as_ref())?;
                required_decimal("bbo.ask_quantity", value.ask_quantity.as_ref())
            }
            Payload::DepthDelta(value) => {
                validate_depth("depth_delta", &value.bid_levels, &value.ask_levels, true)
            }
            Payload::DepthSnapshot(value) => validate_depth(
                "depth_snapshot",
                &value.bid_levels,
                &value.ask_levels,
                false,
            ),
            Payload::MarkPrice(value) => {
                required_decimal("mark_price.mark_price", value.mark_price.as_ref())?;
                optional_decimal(value.index_price.as_ref())?;
                optional_decimal(value.funding_rate.as_ref())?;
                optional_timestamp(value.next_funding_time.as_ref())
            }
            Payload::IndexPrice(value) => {
                required_decimal("index_price.index_price", value.index_price.as_ref())
            }
            Payload::FundingRate(value) => value.validate_contract(),
            Payload::OpenInterest(value) => value.validate_contract(),
            Payload::Liquidation(value) => {
                validate_trade_side("liquidation.side", value.side)?;
                required_decimal("liquidation.price", value.price.as_ref())?;
                required_decimal("liquidation.quantity", value.quantity.as_ref())
            }
            Payload::TakerVolume(value) => {
                required_decimal("taker_volume.buy_volume", value.buy_volume.as_ref())?;
                required_decimal("taker_volume.sell_volume", value.sell_volume.as_ref())
            }
            Payload::LongShortRatio(value) => {
                required_decimal("long_short_ratio.ratio", value.ratio.as_ref())?;
                required_decimal(
                    "long_short_ratio.long_account_percentage",
                    value.long_account_percentage.as_ref(),
                )?;
                required_decimal(
                    "long_short_ratio.short_account_percentage",
                    value.short_account_percentage.as_ref(),
                )?;
                stated_origin("long_short_ratio.ratio_origin", value.ratio_origin)?;
                stated_origin("long_short_ratio.shares_origin", value.shares_origin)
            }
            Payload::TickerStats(value) => {
                if value.last_price.is_none()
                    && value.price_change_percentage.is_none()
                    && value.high_24h.is_none()
                    && value.low_24h.is_none()
                    && value.volume_24h.is_none()
                    && value.quote_volume_24h.is_none()
                {
                    return Err(ContractValidationError::MissingField {
                        field: "ticker_stats.financial_value",
                    });
                }
                optional_decimal(value.last_price.as_ref())?;
                optional_decimal(value.price_change_percentage.as_ref())?;
                optional_decimal(value.high_24h.as_ref())?;
                optional_decimal(value.low_24h.as_ref())?;
                optional_decimal(value.volume_24h.as_ref())?;
                optional_decimal(value.quote_volume_24h.as_ref())
            }
            Payload::OiHistory(value) => {
                require_trimmed("oi_history.interval", &value.interval)?;
                required_decimal("oi_history.open_interest", value.open_interest.as_ref())?;
                optional_decimal(value.open_interest_quote.as_ref())?;
                optional_decimal(value.open_interest_usd.as_ref())?;
                if value.open_interest_quote.is_none() && value.open_interest_quote_origin.is_some()
                {
                    return Err(ContractValidationError::InvalidValue {
                        field: "oi_history.open_interest_quote_origin",
                    });
                }
                stated_origin(
                    "oi_history.open_interest_quote_origin",
                    value.open_interest_quote_origin,
                )
            }
            Payload::TopTraderRatio(value) => {
                required_decimal("top_trader_ratio.ratio", value.ratio.as_ref())?;
                required_decimal(
                    "top_trader_ratio.long_account_percentage",
                    value.long_account_percentage.as_ref(),
                )?;
                required_decimal(
                    "top_trader_ratio.short_account_percentage",
                    value.short_account_percentage.as_ref(),
                )?;
                stated_origin("top_trader_ratio.ratio_origin", value.ratio_origin)?;
                stated_origin("top_trader_ratio.shares_origin", value.shares_origin)
            }
            Payload::Kline(value) => value.validate_contract(),
        }
    }
}

impl ValidateContract for v1::NormalizedMarketEvent {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let identity = self
            .identity
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "normalized_market_event.identity",
            })?;
        identity.validate_contract()?;
        let feed_key = self
            .feed_key
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "normalized_market_event.feed_key",
            })?;
        feed_key.validate_contract()?;
        let family = v1::EventFamily::try_from(feed_key.family).map_err(|_| {
            ContractValidationError::InvalidEnum {
                field: "normalized_market_event.feed_key.family",
                value: feed_key.family,
            }
        })?;
        if let Some(conflation) = &self.conflation {
            conflation.validate_contract()?;
            let superseded = conflation.superseded_feed_sequences.as_ref().ok_or(
                ContractValidationError::MissingField {
                    field: "feed_conflation.superseded_feed_sequences",
                },
            )?;
            if identity.feed_sequence <= superseded.last {
                return Err(ContractValidationError::InvalidValue {
                    field: "normalized_market_event.conflation",
                });
            }
        }
        known_nonzero_enum::<v1::SourceKind>(
            "normalized_market_event.source_kind",
            self.source_kind,
        )?;
        if let Some(source_channel) = self.source_channel {
            known_nonzero_enum::<v1::SourceChannel>(
                "normalized_market_event.source_channel",
                source_channel,
            )?;
        }
        if self.connection_epoch == 0 {
            return Err(ContractValidationError::InvalidValue {
                field: "normalized_market_event.connection_epoch",
            });
        }
        if let (Some(first), Some(last)) = (self.source_sequence_first, self.source_sequence_last) {
            if first > last {
                return Err(ContractValidationError::InvalidValue {
                    field: "normalized_market_event.source_sequence_range",
                });
            }
        }
        for source_timestamp in &self.source_timestamps {
            validate_source_timestamp(
                "normalized_market_event.source_timestamps.kind",
                source_timestamp,
            )?;
        }
        let receive_timestamp =
            self.receive_timestamp
                .as_ref()
                .ok_or(ContractValidationError::MissingField {
                    field: "normalized_market_event.receive_timestamp",
                })?;
        receive_timestamp.validate_contract()?;
        if receive_timestamp.kind != v1::TimestampKind::Receive as i32 {
            return Err(ContractValidationError::InvalidValue {
                field: "normalized_market_event.receive_timestamp.kind",
            });
        }
        let payload = self
            .payload
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "normalized_market_event.payload",
            })?;
        payload.validate_contract()?;
        if payload_family(payload) != Some(family) {
            return Err(ContractValidationError::InvalidValue {
                field: "normalized_market_event.family_payload",
            });
        }
        Ok(())
    }
}

fn required_decimal(
    field: &'static str,
    decimal: Option<&v1::ExactDecimal>,
) -> Result<(), ContractValidationError> {
    decimal
        .ok_or(ContractValidationError::MissingField { field })?
        .validate_contract()
}

fn optional_decimal(decimal: Option<&v1::ExactDecimal>) -> Result<(), ContractValidationError> {
    match decimal {
        Some(decimal) => decimal.validate_contract(),
        None => Ok(()),
    }
}

fn optional_timestamp(timestamp: Option<&v1::Timestamp>) -> Result<(), ContractValidationError> {
    match timestamp {
        Some(timestamp) => timestamp.validate_contract(),
        None => Ok(()),
    }
}

/// A candle's close time: the venue's source time, or a derived time when the
/// venue states none.
pub(crate) fn required_close_time(
    field: &'static str,
    timestamp: Option<&v1::Timestamp>,
) -> Result<i128, ContractValidationError> {
    let timestamp = timestamp.ok_or(ContractValidationError::MissingField { field })?;
    let kind = known_nonzero_enum::<v1::TimestampKind>("timestamp.kind", timestamp.kind)?;
    if !matches!(
        kind,
        v1::TimestampKind::SourceEvent | v1::TimestampKind::Derived
    ) {
        return Err(ContractValidationError::InvalidValue { field });
    }
    timestamp_value_nanos(timestamp)
}

fn required_source_event_time(
    field: &'static str,
    timestamp: Option<&v1::Timestamp>,
) -> Result<i128, ContractValidationError> {
    let timestamp = timestamp.ok_or(ContractValidationError::MissingField { field })?;
    validate_required_timestamp_kind(field, Some(timestamp), v1::TimestampKind::SourceEvent)?;
    timestamp_value_nanos(timestamp)
}

fn timestamp_value_nanos(timestamp: &v1::Timestamp) -> Result<i128, ContractValidationError> {
    let unit = known_nonzero_enum::<v1::TimeUnit>("timestamp.unit", timestamp.unit)?;
    let multiplier = match unit {
        v1::TimeUnit::Nanoseconds => 1_i128,
        v1::TimeUnit::Microseconds => 1_000_i128,
        v1::TimeUnit::Milliseconds => 1_000_000_i128,
        v1::TimeUnit::Seconds => 1_000_000_000_i128,
        v1::TimeUnit::Unspecified => unreachable!(),
    };
    Ok(i128::from(timestamp.epoch_value) * multiplier)
}

fn validate_trade_side(field: &'static str, value: i32) -> Result<(), ContractValidationError> {
    let side = known_nonzero_enum::<v1::MarketSide>(field, value)?;
    if matches!(side, v1::MarketSide::Buy | v1::MarketSide::Sell) {
        Ok(())
    } else {
        Err(ContractValidationError::InvalidValue { field })
    }
}

fn validate_depth(
    field: &'static str,
    bid_levels: &[v1::DepthLevel],
    ask_levels: &[v1::DepthLevel],
    allow_empty: bool,
) -> Result<(), ContractValidationError> {
    if !allow_empty && bid_levels.is_empty() && ask_levels.is_empty() {
        return Err(ContractValidationError::MissingField { field });
    }
    for level in bid_levels.iter().chain(ask_levels) {
        level.validate_contract()?;
    }
    Ok(())
}

/// A present market value defaults to venue origin; an explicit origin must
/// be known. The caller checks whether the value is present.
fn stated_origin(field: &'static str, origin: Option<i32>) -> Result<(), ContractValidationError> {
    match origin {
        None => Ok(()),
        Some(origin) => match v1::ValueOrigin::try_from(origin) {
            Ok(v1::ValueOrigin::Venue | v1::ValueOrigin::Derived) => Ok(()),
            _ => Err(ContractValidationError::InvalidValue { field }),
        },
    }
}
