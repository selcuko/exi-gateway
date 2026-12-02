//! Additive historical queries, identities and continuation validation.
use crate::public_catalog::required_positive_decimal;
use crate::public_catalog::{canonicalize_timestamp, required_source_event_time};
use crate::validation::{
    known_nonzero_enum, require_asset, require_trimmed, validate_market_type,
    validate_nonnegative_decimal, validate_positive_duration, validate_required_timestamp_kind,
    validate_venue,
};
use crate::{v1, ContractValidationError, ValidateContract};
use prost::Message;
use sha2::{Digest, Sha256};

pub(crate) fn required<'a, T: ValidateContract>(
    value: Option<&'a T>,
    field: &'static str,
) -> Result<&'a T, ContractValidationError> {
    let value = value.ok_or(ContractValidationError::MissingField { field })?;
    value.validate_contract()?;
    Ok(value)
}
pub(crate) fn invalid(field: &'static str) -> ContractValidationError {
    ContractValidationError::InvalidValue { field }
}
pub(crate) fn page_size(size: u32) -> Result<(), ContractValidationError> {
    if (1..=crate::MAX_HISTORICAL_KLINE_PAGE_SIZE).contains(&size) {
        Ok(())
    } else {
        Err(invalid("history.page_size"))
    }
}
pub(crate) fn window(
    start: Option<&v1::Timestamp>,
    end: Option<&v1::Timestamp>,
) -> Result<(i128, i128), ContractValidationError> {
    let start = required_source_event_time("history.start_time", start)?;
    let end = required_source_event_time("history.end_time_exclusive", end)?;
    if start >= end {
        return Err(invalid("history.time_range"));
    }
    Ok((start, end))
}
pub(crate) fn fingerprint(operation: &str, request: &impl Message) -> Vec<u8> {
    let mut hash = Sha256::new();
    hash.update(b"exi-history-v1\0");
    hash.update(operation.as_bytes());
    hash.update([0]);
    hash.update(request.encode_to_vec());
    hash.finalize().to_vec()
}
pub(crate) fn observed(value: Option<&v1::Timestamp>) -> Result<(), ContractValidationError> {
    validate_required_timestamp_kind("history.observed_at", value, v1::TimestampKind::Producer)
}

impl ValidateContract for v1::IndexIdentity {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_venue(self.venue)?;
        validate_market_type(self.market_type)?;
        require_trimmed("index.native_index_symbol", &self.native_index_symbol)?;
        require_asset("index.quote_asset", &self.quote_asset)
    }
}
impl ValidateContract for v1::CurrencyStatisticsIdentity {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_venue(self.venue)?;
        validate_market_type(self.market_type)?;
        require_asset("currency_statistics.currency", &self.currency)
    }
}
impl ValidateContract for v1::ContractGroupIdentity {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_venue(self.venue)?;
        if validate_market_type(self.market_type)? != v1::MarketType::Futures {
            return Err(invalid("contract_group.market_type"));
        }
        known_nonzero_enum::<v1::ContractPeriod>(
            "contract_group.contract_period",
            self.contract_period,
        )?;
        require_trimmed("contract_group.native_pair", &self.native_pair)?;
        require_asset("contract_group.settlement_asset", &self.settlement_asset)
    }
}
impl v1::HistoricalStatisticsScope {
    pub fn venue_market(&self) -> Result<(i32, i32), ContractValidationError> {
        self.validate_contract()?;
        use v1::historical_statistics_scope::Scope;
        Ok(match self.scope.as_ref().expect("validated scope") {
            Scope::Instrument(v) => (v.venue, v.market_type),
            Scope::Currency(v) => (v.venue, v.market_type),
            Scope::ContractGroup(v) => (v.venue, v.market_type),
        })
    }
}
impl ValidateContract for v1::HistoricalStatisticsScope {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::historical_statistics_scope::Scope;
        match self.scope.as_ref() {
            Some(Scope::Instrument(v)) => v.validate_contract(),
            Some(Scope::Currency(v)) => v.validate_contract(),
            Some(Scope::ContractGroup(v)) => v.validate_contract(),
            None => Err(invalid("historical_statistics.scope")),
        }
    }
}
impl ValidateContract for v1::HistoricalRecordIdentity {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        if self.native_id.is_empty() && self.source_time.is_none() && self.native_sequence.is_none()
        {
            return Err(invalid("history.record.identity"));
        }
        if !self.native_id.is_empty() {
            require_trimmed("history.record.native_id", &self.native_id)?;
        }
        if let Some(v) = &self.native_sequence {
            require_trimmed("history.record.native_sequence", v)?;
        }
        if let Some(t) = &self.source_time {
            required_source_event_time("history.record.source_time", Some(t))?;
        }
        Ok(())
    }
}
impl ValidateContract for v1::HistoricalPageContinuation {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        window(self.start_time.as_ref(), self.end_time_exclusive.as_ref())?;
        if self.query_fingerprint_sha256.len() != 32 || self.boundary_rows.len() > 1000 {
            return Err(invalid("history.continuation"));
        }
        for (i, row) in self.boundary_rows.iter().enumerate() {
            row.validate_contract()?;
            if self.boundary_rows[..i].contains(row) {
                return Err(invalid("history.continuation.boundary_rows"));
            }
        }
        Ok(())
    }
}
impl ValidateContract for v1::HistoricalQuantity {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(self.value.as_ref(), "historical_quantity.value")?;
        let unit =
            known_nonzero_enum::<v1::HistoricalValueUnit>("historical_quantity.unit", self.unit)?;
        if matches!(
            unit,
            v1::HistoricalValueUnit::BaseAsset | v1::HistoricalValueUnit::QuoteAsset
        ) && self.asset.is_none()
        {
            return Err(invalid("historical_quantity.asset"));
        }
        if let Some(asset) = &self.asset {
            require_asset("historical_quantity.asset", asset)?;
        }
        Ok(())
    }
}

macro_rules! history_request {
    ($type:ident, $scope:ident, $stats:expr, $extra:expr) => {
        impl v1::$type {
            pub fn query_fingerprint(&self) -> Vec<u8> {
                let mut query = self.clone();
                query.continuation = None;
                query.demand_class = 0;
                canonicalize_timestamp(&mut query.start_time);
                canonicalize_timestamp(&mut query.end_time_exclusive);
                fingerprint(stringify!($type), &query)
            }
            pub fn venue_market(&self) -> Result<(i32, i32), ContractValidationError> {
                let scope = required(self.$scope.as_ref(), "history.scope")?;
                ($stats)(scope)
            }
        }
        impl ValidateContract for v1::$type {
            fn validate_contract(&self) -> Result<(), ContractValidationError> {
                let (venue, _) = self.venue_market()?;
                let (start, end) =
                    window(self.start_time.as_ref(), self.end_time_exclusive.as_ref())?;
                page_size(self.page_size)?;
                known_nonzero_enum::<v1::DemandClass>("history.demand_class", self.demand_class)?;
                if let Some(account) = &self.credential_account {
                    account.validate_contract()?;
                    if account.venue != venue {
                        return Err(invalid("history.credential_account"));
                    }
                }
                ($extra)(self)?;
                if let Some(next) = &self.continuation {
                    next.validate_contract()?;
                    let (ns, ne) =
                        window(next.start_time.as_ref(), next.end_time_exclusive.as_ref())?;
                    if ns < start
                        || ne > end
                        || next.query_fingerprint_sha256 != self.query_fingerprint()
                    {
                        return Err(invalid("history.continuation.query"));
                    }
                }
                Ok(())
            }
        }
    };
}
macro_rules! instrument_request {
    ($type:ident, $extra:expr) => {
        history_request!(
            $type,
            instrument,
            |s: &v1::InstrumentIdentity| Ok((s.venue, s.market_type)),
            $extra
        );
    };
}
macro_rules! index_request {
    ($type:ident, $extra:expr) => {
        history_request!(
            $type,
            index,
            |s: &v1::IndexIdentity| Ok((s.venue, s.market_type)),
            $extra
        );
    };
}
macro_rules! statistics_request {
    ($type:ident, $extra:expr) => {
        history_request!(
            $type,
            scope,
            v1::HistoricalStatisticsScope::venue_market,
            $extra
        );
    };
}
instrument_request!(HistoricalTradeRequest, |v: &v1::HistoricalTradeRequest| {
    known_nonzero_enum::<v1::HistoricalTradeKind>("history.trade.kind", v.kind)?;
    if let Some(id) = &v.native_start_id {
        require_trimmed("history.trade.native_start_id", id)?;
    }
    Ok(())
});
instrument_request!(HistoricalBboRequest, |_: &v1::HistoricalBboRequest| Ok(()));
instrument_request!(
    HistoricalMarkPriceRequest,
    |_: &v1::HistoricalMarkPriceRequest| Ok(())
);
index_request!(
    HistoricalIndexPriceRequest,
    |_: &v1::HistoricalIndexPriceRequest| Ok(())
);
index_request!(
    HistoricalIndexPriceKlineRequest,
    |v: &v1::HistoricalIndexPriceKlineRequest| require_trimmed("history.interval", &v.interval)
);
statistics_request!(
    HistoricalOpenInterestRequest,
    |v: &v1::HistoricalOpenInterestRequest| require_trimmed("history.interval", &v.interval)
);
statistics_request!(
    HistoricalLongShortRatioRequest,
    |v: &v1::HistoricalLongShortRatioRequest| {
        require_trimmed("history.interval", &v.interval)?;
        known_nonzero_enum::<v1::HistoricalRatioKind>("history.ratio.kind", v.kind)?;
        Ok(())
    }
);
statistics_request!(
    HistoricalTopTraderRatioRequest,
    |v: &v1::HistoricalTopTraderRatioRequest| {
        require_trimmed("history.interval", &v.interval)?;
        known_nonzero_enum::<v1::HistoricalRatioKind>("history.ratio.kind", v.kind)?;
        if v.kind == v1::HistoricalRatioKind::MarginLoans as i32 {
            return Err(invalid("history.top_ratio.kind"));
        }
        Ok(())
    }
);
statistics_request!(
    HistoricalTakerVolumeRequest,
    |v: &v1::HistoricalTakerVolumeRequest| require_trimmed("history.interval", &v.interval)
);
instrument_request!(
    HistoricalLiquidationRequest,
    |v: &v1::HistoricalLiquidationRequest| {
        known_nonzero_enum::<v1::HistoricalLiquidationKind>("history.liquidation.kind", v.kind)?;
        Ok(())
    }
);
instrument_request!(
    HistoricalRateKlineRequest,
    |v: &v1::HistoricalRateKlineRequest| {
        require_trimmed("history.interval", &v.interval)?;
        known_nonzero_enum::<v1::HistoricalRateKind>("history.rate.kind", v.kind)?;
        Ok(())
    }
);
history_request!(
    HistoricalContinuousKlineRequest,
    contract_group,
    |s: &v1::ContractGroupIdentity| Ok((s.venue, s.market_type)),
    |v: &v1::HistoricalContinuousKlineRequest| {
        require_trimmed("history.interval", &v.interval)?;
        if v.contract_group
            .as_ref()
            .is_some_and(|g| g.contract_period == v1::ContractPeriod::All as i32)
        {
            return Err(invalid("history.continuous.contract_period"));
        }
        Ok(())
    }
);
impl ValidateContract for v1::RecentDepthCommitRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(self.instrument.as_ref(), "recent_depth.instrument")?;
        page_size(self.count)?;
        known_nonzero_enum::<v1::DemandClass>("recent_depth.demand_class", self.demand_class)?;
        Ok(())
    }
}
impl ValidateContract for v1::RecentIndexPriceRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(self.index.as_ref(), "recent_index.index")?;
        known_nonzero_enum::<v1::DemandClass>("recent_index.demand_class", self.demand_class)?;
        Ok(())
    }
}

macro_rules! history_page {
    ($page:ident, $scope:ident, $rows:ident, $result:ident, $module:ident) => {
        impl ValidateContract for v1::$page {
            fn validate_contract(&self) -> Result<(), ContractValidationError> {
                required(self.$scope.as_ref(), "history.page.scope")?;
                observed(self.observed_at.as_ref())?;
                if self.$rows.len() + self.refused_rows.len() > 1000 {
                    return Err(invalid("history.page.records"));
                }
                for row in &self.$rows {
                    row.validate_contract()?;
                }
                for row in &self.refused_rows {
                    row.validate_contract()?;
                }
                if let Some(next) = &self.continuation {
                    next.validate_contract()?;
                }
                Ok(())
            }
        }
        impl ValidateContract for v1::$result {
            fn validate_contract(&self) -> Result<(), ContractValidationError> {
                match self.outcome.as_ref() {
                    Some(v1::$module::Outcome::Page(v)) => v.validate_contract(),
                    Some(v1::$module::Outcome::Problem(v)) => v.validate_contract(),
                    None => Err(invalid("history.result.outcome")),
                }
            }
        }
    };
}
history_page!(
    HistoricalTradePage,
    instrument,
    records,
    HistoricalTradeResult,
    historical_trade_result
);
history_page!(
    HistoricalBboPage,
    instrument,
    records,
    HistoricalBboResult,
    historical_bbo_result
);
history_page!(
    HistoricalMarkPricePage,
    instrument,
    records,
    HistoricalMarkPriceResult,
    historical_mark_price_result
);
history_page!(
    HistoricalIndexPricePage,
    index,
    records,
    HistoricalIndexPriceResult,
    historical_index_price_result
);
history_page!(
    HistoricalIndexPriceKlinePage,
    index,
    records,
    HistoricalIndexPriceKlineResult,
    historical_index_price_kline_result
);
history_page!(
    HistoricalOpenInterestPage,
    scope,
    records,
    HistoricalOpenInterestResult,
    historical_open_interest_result
);
history_page!(
    HistoricalLongShortRatioPage,
    scope,
    records,
    HistoricalLongShortRatioResult,
    historical_long_short_ratio_result
);
history_page!(
    HistoricalTopTraderRatioPage,
    scope,
    records,
    HistoricalTopTraderRatioResult,
    historical_top_trader_ratio_result
);
history_page!(
    HistoricalTakerVolumePage,
    scope,
    records,
    HistoricalTakerVolumeResult,
    historical_taker_volume_result
);
history_page!(
    HistoricalLiquidationPage,
    instrument,
    records,
    HistoricalLiquidationResult,
    historical_liquidation_result
);
history_page!(
    HistoricalContinuousKlinePage,
    contract_group,
    records,
    HistoricalContinuousKlineResult,
    historical_continuous_kline_result
);
history_page!(
    HistoricalRateKlinePage,
    instrument,
    records,
    HistoricalRateKlineResult,
    historical_rate_kline_result
);
impl ValidateContract for v1::HistoricalTrade {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(self.identity.as_ref(), "historical_trade.identity")?;
        known_nonzero_enum::<v1::HistoricalTradeKind>("historical_trade.kind", self.kind)?;
        required_positive_decimal("historical_trade.price", self.price.as_ref())?;
        let q = required(self.quantity.as_ref(), "historical_trade.quantity")?;
        validate_nonnegative_decimal(
            "historical_trade.quantity",
            required(q.value.as_ref(), "historical_trade.quantity")?,
        )?;
        if let Some(side) = self.taker_side {
            known_nonzero_enum::<v1::OrderSide>("historical_trade.taker_side", side)?;
        }
        for id in [&self.first_trade_id, &self.last_trade_id]
            .into_iter()
            .flatten()
        {
            require_trimmed("historical_trade.native_trade_id", id)?;
        }
        if let Some(q) = &self.quote_quantity {
            q.validate_contract()?;
        }
        validate_required_timestamp_kind(
            "historical_trade.receive_time",
            self.receive_time.as_ref(),
            v1::TimestampKind::Receive,
        )?;
        Ok(())
    }
}
impl ValidateContract for v1::HistoricalBbo {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(self.identity.as_ref(), "historical_bbo.identity")?;
        required_positive_decimal("historical_bbo.bid_price", self.bid_price.as_ref())?;
        required_positive_decimal("historical_bbo.ask_price", self.ask_price.as_ref())?;
        for q in [&self.bid_quantity, &self.ask_quantity]
            .into_iter()
            .flatten()
        {
            q.validate_contract()?;
            validate_nonnegative_decimal(
                "historical_bbo.quantity",
                required(q.value.as_ref(), "historical_bbo.quantity")?,
            )?;
        }
        Ok(())
    }
}
impl ValidateContract for v1::HistoricalMarkPrice {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(self.identity.as_ref(), "historical_mark_price.identity")?;
        required_positive_decimal("historical_mark_price.price", self.price.as_ref())?;
        Ok(())
    }
}
impl ValidateContract for v1::HistoricalIndexPrice {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(self.identity.as_ref(), "historical_index_price.identity")?;
        required_positive_decimal("historical_index_price.price", self.price.as_ref())?;
        if let Some(d) = &self.source_granularity {
            validate_positive_duration("historical_index_price.source_granularity", Some(d))?;
        }
        Ok(())
    }
}
impl ValidateContract for v1::HistoricalPriceCandle {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let open = required_source_event_time(
            "historical_price_candle.open_time",
            self.open_time.as_ref(),
        )?;
        let close = crate::market_data::required_close_time(
            "historical_price_candle.close_time",
            self.close_time.as_ref(),
        )?;
        if open >= close {
            return Err(invalid("historical_price_candle.time_range"));
        }
        for d in [&self.open, &self.high, &self.low, &self.close] {
            required_positive_decimal("historical_price_candle.price", d.as_ref())?;
        }
        Ok(())
    }
}
impl ValidateContract for v1::HistoricalOpenInterest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(self.identity.as_ref(), "historical_oi.identity")?;
        require_trimmed("historical_oi.interval", &self.interval)?;
        required(self.open_interest.as_ref(), "historical_oi.value")?;
        for q in &self.additional_values {
            q.validate_contract()?;
        }
        Ok(())
    }
}
impl ValidateContract for v1::HistoricalRatio {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(self.identity.as_ref(), "historical_ratio.identity")?;
        require_trimmed("historical_ratio.interval", &self.interval)?;
        require_trimmed(
            "historical_ratio.native_population",
            &self.native_population,
        )?;
        known_nonzero_enum::<v1::HistoricalRatioKind>("historical_ratio.kind", self.kind)?;
        required(self.ratio.as_ref(), "historical_ratio.ratio")?;
        let proportions = self.long_proportion.is_some() || self.short_proportion.is_some();
        if proportions != self.proportion_unit.is_some() {
            return Err(invalid("historical_ratio.proportion_unit"));
        }
        if let Some(unit) = self.proportion_unit {
            let unit = known_nonzero_enum::<v1::HistoricalValueUnit>(
                "historical_ratio.proportion_unit",
                unit,
            )?;
            if !matches!(
                unit,
                v1::HistoricalValueUnit::Fraction | v1::HistoricalValueUnit::Percent
            ) {
                return Err(invalid("historical_ratio.proportion_unit"));
            }
        }
        for d in [&self.long_proportion, &self.short_proportion]
            .into_iter()
            .flatten()
        {
            d.validate_contract()?;
        }
        Ok(())
    }
}
impl ValidateContract for v1::HistoricalTakerVolume {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(self.identity.as_ref(), "historical_taker_volume.identity")?;
        require_trimmed("historical_taker_volume.interval", &self.interval)?;
        match self.volumes.as_ref() {
            Some(v1::historical_taker_volume::Volumes::BuySell(v)) => v.validate_contract()?,
            Some(v1::historical_taker_volume::Volumes::LongShort(v)) => v.validate_contract()?,
            None => return Err(invalid("historical_taker_volume.volumes")),
        }
        Ok(())
    }
}
impl ValidateContract for v1::HistoricalLiquidationOrder {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(self.identity.as_ref(), "historical_liquidation.identity")?;
        known_nonzero_enum::<v1::HistoricalLiquidationKind>(
            "historical_liquidation.kind",
            self.kind,
        )?;
        known_nonzero_enum::<v1::OrderSide>("historical_liquidation.side", self.side)?;
        required_positive_decimal("historical_liquidation.price", self.price.as_ref())?;
        required(
            self.order_quantity.as_ref(),
            "historical_liquidation.order_quantity",
        )?;
        if let Some(q) = &self.executed_quantity {
            q.validate_contract()?;
        }
        Ok(())
    }
}
impl ValidateContract for v1::HistoricalContinuousKline {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(self.prices.as_ref(), "historical_continuous.prices")?;
        required(self.volume.as_ref(), "historical_continuous.volume")?;
        if let Some(q) = &self.quote_or_base_volume {
            q.validate_contract()?;
        }
        Ok(())
    }
}
impl ValidateContract for v1::HistoricalRateCandle {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let open = required_source_event_time(
            "historical_rate_candle.open_time",
            self.open_time.as_ref(),
        )?;
        let close = crate::market_data::required_close_time(
            "historical_rate_candle.close_time",
            self.close_time.as_ref(),
        )?;
        if open >= close {
            return Err(invalid("historical_rate_candle.time_range"));
        }
        for d in [&self.open, &self.high, &self.low, &self.close] {
            required(d.as_ref(), "historical_rate_candle.rate")?;
        }
        known_nonzero_enum::<v1::HistoricalRateKind>("historical_rate_candle.kind", self.kind)?;
        Ok(())
    }
}
impl ValidateContract for v1::HistoricalDepthLevel {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required_positive_decimal("historical_depth_level.price", self.price.as_ref())?;
        let q = required(self.quantity.as_ref(), "historical_depth_level.quantity")?;
        validate_nonnegative_decimal(
            "historical_depth_level.quantity",
            required(q.value.as_ref(), "historical_depth_level.quantity")?,
        )?;
        Ok(())
    }
}
impl ValidateContract for v1::RecentDepthCommit {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        require_trimmed("recent_depth.native_version", &self.native_version)?;
        if let Some(t) = &self.source_time {
            required_source_event_time("recent_depth.source_time", Some(t))?;
        }
        validate_required_timestamp_kind(
            "recent_depth.receive_time",
            self.receive_time.as_ref(),
            v1::TimestampKind::Receive,
        )?;
        for level in self.bids.iter().chain(&self.asks) {
            level.validate_contract()?;
        }
        Ok(())
    }
}
impl ValidateContract for v1::RecentDepthCommitPage {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(self.instrument.as_ref(), "recent_depth.instrument")?;
        observed(self.observed_at.as_ref())?;
        if self.commits.len() > 1000 {
            return Err(invalid("recent_depth.commits"));
        }
        for commit in &self.commits {
            commit.validate_contract()?;
        }
        Ok(())
    }
}
impl ValidateContract for v1::RecentIndexPricePage {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        required(self.index.as_ref(), "recent_index.index")?;
        observed(self.observed_at.as_ref())?;
        let range = required(self.native_range.as_ref(), "recent_index.native_range")?;
        let multiplier = match v1::TimeUnit::try_from(range.unit)
            .map_err(|_| invalid("recent_index.native_range"))?
        {
            v1::TimeUnit::Seconds => 1_u128,
            v1::TimeUnit::Milliseconds => 1000,
            v1::TimeUnit::Microseconds => 1000000,
            v1::TimeUnit::Nanoseconds => 1000000000,
            v1::TimeUnit::Unspecified => return Err(invalid("recent_index.native_range")),
        };
        if u128::from(range.duration_value) != 3600 * multiplier || self.records.len() > 1000 {
            return Err(invalid("recent_index.native_range"));
        }
        for row in &self.records {
            row.validate_contract()?;
        }
        Ok(())
    }
}
impl ValidateContract for v1::TakerBuySellVolumes {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let a = required(self.buy_volume.as_ref(), "taker_volumes.first")?;
        let b = required(self.sell_volume.as_ref(), "taker_volumes.second")?;
        if a.unit != b.unit || a.asset != b.asset {
            return Err(invalid("taker_volumes.units"));
        }
        Ok(())
    }
}
impl ValidateContract for v1::TakerLongShortVolumes {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        let a = required(self.long_volume.as_ref(), "taker_volumes.first")?;
        let b = required(self.short_volume.as_ref(), "taker_volumes.second")?;
        if a.unit != b.unit || a.asset != b.asset {
            return Err(invalid("taker_volumes.units"));
        }
        Ok(())
    }
}
impl ValidateContract for v1::RecentDepthCommitResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        match self.outcome.as_ref() {
            Some(v1::recent_depth_commit_result::Outcome::Page(v)) => v.validate_contract(),
            Some(v1::recent_depth_commit_result::Outcome::Problem(v)) => v.validate_contract(),
            None => Err(invalid("history.result.outcome")),
        }
    }
}
impl ValidateContract for v1::RecentIndexPriceResult {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        match self.outcome.as_ref() {
            Some(v1::recent_index_price_result::Outcome::Page(v)) => v.validate_contract(),
            Some(v1::recent_index_price_result::Outcome::Problem(v)) => v.validate_contract(),
            None => Err(invalid("history.result.outcome")),
        }
    }
}

impl v1::HistoricalPageContinuation {
    /// A continuation must narrow the remaining half-open window or advance
    /// the native cursor. Boundary identities alone do not prove dense-page progress.
    pub fn advances(
        &self,
        previous: Option<&Self>,
        original_start: Option<&v1::Timestamp>,
        original_end: Option<&v1::Timestamp>,
    ) -> Result<bool, ContractValidationError> {
        self.validate_contract()?;
        let (start, end) = window(self.start_time.as_ref(), self.end_time_exclusive.as_ref())?;
        let (before_start, before_end) = if let Some(previous) = previous {
            window(
                previous.start_time.as_ref(),
                previous.end_time_exclusive.as_ref(),
            )?
        } else {
            window(original_start, original_end)?
        };
        if start < before_start || end > before_end {
            return Ok(false);
        }
        let cursor_advanced = !self.native_cursor.is_empty()
            && previous.is_none_or(|p| p.native_cursor != self.native_cursor);
        Ok(start > before_start || end < before_end || cursor_advanced)
    }
    /// Inclusive-boundary exclusion compares native identities, never time alone.
    pub fn already_delivered(
        &self,
        identity: &v1::HistoricalRecordIdentity,
    ) -> Result<bool, ContractValidationError> {
        self.validate_contract()?;
        identity.validate_contract()?;
        for delivered in &self.boundary_rows {
            let same_time = match (&delivered.source_time, &identity.source_time) {
                (Some(a), Some(b)) => {
                    crate::public_catalog::timestamp_nanos(a)?
                        == crate::public_catalog::timestamp_nanos(b)?
                }
                (None, None) => true,
                _ => false,
            };
            if same_time
                && delivered.native_id == identity.native_id
                && delivered.native_sequence == identity.native_sequence
            {
                return Ok(true);
            }
        }
        Ok(false)
    }
}
