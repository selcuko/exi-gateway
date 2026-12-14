use super::{MexcEndpoint, MexcHttpMethod, MexcRequestError, MexcRestCall};
use crate::venue::execution_seam::unsupported_order_type;
use crate::venue::{format_venue_decimal, VenueDecimalError};
use exi_contract::v1;
use exi_contract::ValidateVenueRead;
use exi_contract::{ContractValidationError, ValidateContract};
use thiserror::Error;

const MEXC_SPOT_TRADE_PAGE_LIMIT: u32 = 1_000;

#[derive(Debug, Error)]
pub enum MexcSpotExecutionCodecError {
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
    #[error(transparent)]
    Decimal(#[from] VenueDecimalError),
    #[error(transparent)]
    Request(#[from] MexcRequestError),
    #[error("MEXC spot request names another venue")]
    WrongVenue,
    #[error("MEXC spot request names a non-spot market or wallet")]
    WrongMarket,
    #[error("MEXC spot does not support this operation: {0}")]
    Unsupported(&'static str),
    #[error("MEXC spot request is missing a field validated as required: {0}")]
    MissingField(&'static str),
    #[error("MEXC spot timestamp must be nonnegative integral milliseconds")]
    InvalidTimestamp,
    #[error("MEXC spot request JSON serialization failed")]
    Json(#[from] serde_json::Error),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MexcSpotOrderPlacementPlan {
    submit: MexcRestCall,
}

#[derive(Debug, Clone, PartialEq)]
pub struct MexcSpotCancelReplacePlan {
    cancel_request: v1::CancelOrderRequest,
    cancel_call: MexcRestCall,
    replacement_request: v1::PlaceOrderRequest,
    replacement: MexcSpotOrderPlacementPlan,
}

impl MexcSpotCancelReplacePlan {
    #[must_use]
    pub const fn cancel_request(&self) -> &v1::CancelOrderRequest {
        &self.cancel_request
    }

    #[must_use]
    pub const fn cancel_call(&self) -> &MexcRestCall {
        &self.cancel_call
    }

    #[must_use]
    pub const fn replacement_request(&self) -> &v1::PlaceOrderRequest {
        &self.replacement_request
    }

    #[must_use]
    pub const fn replacement(&self) -> &MexcSpotOrderPlacementPlan {
        &self.replacement
    }
}

impl MexcSpotOrderPlacementPlan {
    #[must_use]
    pub const fn submit(&self) -> &MexcRestCall {
        &self.submit
    }
}

pub struct MexcSpotExecutionCodec;

impl MexcSpotExecutionCodec {
    /// The signed spot account read, used to learn what MEXC states about a key.
    pub fn account() -> Result<MexcRestCall, MexcSpotExecutionCodecError> {
        account_call()
    }

    /// The uid of the account the key belongs to.
    pub fn uid() -> Result<MexcRestCall, MexcSpotExecutionCodecError> {
        Ok(MexcRestCall::new(
            MexcEndpoint::SpotUid,
            MexcHttpMethod::Get,
            Vec::<(String, String)>::new(),
            None,
        )?)
    }

    pub fn place_order(
        request: &v1::PlaceOrderRequest,
    ) -> Result<MexcSpotOrderPlacementPlan, MexcSpotExecutionCodecError> {
        request.validate_contract()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(MexcSpotExecutionCodecError::MissingField("account_scope"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(MexcSpotExecutionCodecError::MissingField("instrument"))?;
        require_spot_scope(scope)?;
        require_spot_instrument(instrument)?;

        let side = order_side(request.side)?;
        let order_type = v1::OrderType::try_from(request.order_type)
            .map_err(|_| MexcSpotExecutionCodecError::Unsupported("unknown order type"))?;
        let parameters = match order_type {
            v1::OrderType::Limit => {
                let constraint =
                    v1::OrderExecutionConstraint::try_from(request.execution_constraint.ok_or(
                        MexcSpotExecutionCodecError::MissingField("execution_constraint"),
                    )?)
                    .map_err(|_| {
                        MexcSpotExecutionCodecError::Unsupported("unknown execution constraint")
                    })?;
                let venue_type = match constraint {
                    v1::OrderExecutionConstraint::PostOnly => "LIMIT_MAKER",
                    v1::OrderExecutionConstraint::Gtc => "LIMIT",
                    v1::OrderExecutionConstraint::Ioc
                    | v1::OrderExecutionConstraint::Fok
                    | v1::OrderExecutionConstraint::Rpi
                    | v1::OrderExecutionConstraint::Gtd
                    | v1::OrderExecutionConstraint::Unspecified => {
                        return Err(MexcSpotExecutionCodecError::Unsupported(
                            "spot limit constraint",
                        ));
                    }
                };
                let quantity = base_quantity(request.size.as_ref())?;
                let price = format_venue_decimal(
                    request
                        .price
                        .as_ref()
                        .ok_or(MexcSpotExecutionCodecError::MissingField("price"))?,
                )?;
                vec![
                    ("symbol", instrument.venue_symbol.clone()),
                    ("side", side.to_owned()),
                    ("type", venue_type.to_owned()),
                    ("quantity", quantity),
                    ("price", price),
                    ("newClientOrderId", request.client_order_id.clone()),
                ]
            }
            v1::OrderType::Market => {
                let quantity = base_quantity(request.size.as_ref())?;
                vec![
                    ("symbol", instrument.venue_symbol.clone()),
                    ("side", side.to_owned()),
                    ("type", "MARKET".to_owned()),
                    ("quantity", quantity),
                    ("newClientOrderId", request.client_order_id.clone()),
                ]
            }
            unsupported @ (v1::OrderType::OptimalLimitIoc | v1::OrderType::Unspecified) => {
                return Err(MexcSpotExecutionCodecError::Unsupported(
                    unsupported_order_type(unsupported),
                ));
            }
        };
        let submit = MexcRestCall::new(
            MexcEndpoint::SpotOrder,
            MexcHttpMethod::Post,
            parameters,
            None,
        )?;
        Ok(MexcSpotOrderPlacementPlan { submit })
    }

    pub fn cancel_order(
        request: &v1::CancelOrderRequest,
    ) -> Result<MexcRestCall, MexcSpotExecutionCodecError> {
        request.validate_contract()?;
        let selector = request
            .order
            .as_ref()
            .ok_or(MexcSpotExecutionCodecError::MissingField("order"))?;
        let (scope, instrument) = selector_context(selector)?;
        require_spot_scope(scope)?;
        require_spot_instrument(instrument)?;
        let (name, value) = selector_parameter(selector)?;
        order_call(MexcHttpMethod::Delete, instrument, name, value)
    }

    pub fn cancel_replace_order(
        request: &v1::CancelReplaceOrderRequest,
    ) -> Result<MexcSpotCancelReplacePlan, MexcSpotExecutionCodecError> {
        request.validate_contract()?;
        let canceled_order = request
            .canceled_order
            .as_ref()
            .ok_or(MexcSpotExecutionCodecError::MissingField("canceled_order"))?;
        let (scope, instrument) = selector_context(canceled_order)?;
        require_spot_scope(scope)?;
        require_spot_instrument(instrument)?;
        if !matches!(
            canceled_order.order_id,
            Some(v1::order_selector::OrderId::ClientOrderId(_))
        ) {
            return Err(MexcSpotExecutionCodecError::Unsupported(
                "cancel-replace without original client order ID",
            ));
        }
        let cancel_request = v1::CancelOrderRequest {
            mutation: request.mutation.clone(),
            order: Some(canceled_order.clone()),
        };
        let cancel_call = Self::cancel_order(&cancel_request)?;
        let replacement_request = v1::PlaceOrderRequest {
            mutation: request.mutation.clone(),
            account_scope: Some(scope.clone()),
            instrument: Some(instrument.clone()),
            side: request.replacement_side,
            order_type: v1::OrderType::Limit as i32,
            size: request.replacement_size.clone(),
            price: Some(request.replacement_price.clone().ok_or(
                MexcSpotExecutionCodecError::MissingField("replacement_price"),
            )?),
            execution_constraint: Some(v1::OrderExecutionConstraint::PostOnly as i32),
            reduce_only: false,
            position_side: v1::PositionSide::OneWay as i32,
            margin_side_effect: v1::MarginSideEffect::None as i32,
            client_order_id: request.replacement_client_order_id.clone(),
            risk_reducing_exit: None,
            margin_mode: v1::MarginMode::Unspecified as i32,
            read_back: false,
        };
        let replacement = Self::place_order(&replacement_request)?;
        Ok(MexcSpotCancelReplacePlan {
            cancel_request,
            cancel_call,
            replacement_request,
            replacement,
        })
    }

    pub fn cancel_all_orders(
        request: &v1::CancelAllOrdersRequest,
    ) -> Result<MexcRestCall, MexcSpotExecutionCodecError> {
        request.validate_contract()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(MexcSpotExecutionCodecError::MissingField("account_scope"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(MexcSpotExecutionCodecError::MissingField("instrument"))?;
        require_spot_scope(scope)?;
        require_spot_instrument(instrument)?;
        Ok(MexcRestCall::new(
            MexcEndpoint::SpotOpenOrders,
            MexcHttpMethod::Delete,
            [("symbol", instrument.venue_symbol.as_str())],
            None,
        )?)
    }

    /// The read of one order a cancel answer named, by its venue id. MEXC's
    /// cancel answer states no time and this read does.
    pub fn canceled_order_read(
        instrument: &v1::InstrumentIdentity,
        exchange_order_id: &str,
    ) -> Result<MexcRestCall, MexcSpotExecutionCodecError> {
        order_call(
            MexcHttpMethod::Get,
            instrument,
            "orderId",
            exchange_order_id,
        )
    }

    pub fn get_order(
        request: &v1::GetOrderRequest,
    ) -> Result<MexcRestCall, MexcSpotExecutionCodecError> {
        request.validate_venue_read()?;
        let selector = request
            .order
            .as_ref()
            .ok_or(MexcSpotExecutionCodecError::MissingField("order"))?;
        let (scope, instrument) = selector_context(selector)?;
        require_spot_scope(scope)?;
        require_spot_instrument(instrument)?;
        let (name, value) = selector_parameter(selector)?;
        order_call(MexcHttpMethod::Get, instrument, name, value)
    }

    pub fn get_open_orders(
        request: &v1::GetOpenOrdersRequest,
    ) -> Result<MexcRestCall, MexcSpotExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(MexcSpotExecutionCodecError::MissingField("account_scope"))?;
        require_spot_scope(scope)?;
        let query = match &request.instrument {
            Some(instrument) => {
                require_spot_instrument(instrument)?;
                vec![("symbol".to_owned(), instrument.venue_symbol.clone())]
            }
            None => Vec::new(),
        };
        Ok(MexcRestCall::new(
            MexcEndpoint::SpotOpenOrders,
            MexcHttpMethod::Get,
            query,
            None,
        )?)
    }

    pub fn get_account_snapshot(
        request: &v1::GetAccountSnapshotRequest,
    ) -> Result<MexcRestCall, MexcSpotExecutionCodecError> {
        request.validate_venue_read()?;
        require_spot_scope(
            request
                .account_scope
                .as_ref()
                .ok_or(MexcSpotExecutionCodecError::MissingField("account_scope"))?,
        )?;
        account_call()
    }

    pub fn get_balances(
        request: &v1::GetBalancesRequest,
    ) -> Result<MexcRestCall, MexcSpotExecutionCodecError> {
        request.validate_venue_read()?;
        require_spot_scope(
            request
                .account_scope
                .as_ref()
                .ok_or(MexcSpotExecutionCodecError::MissingField("account_scope"))?,
        )?;
        account_call()
    }

    pub fn get_fills(
        request: &v1::GetFillsRequest,
    ) -> Result<MexcRestCall, MexcSpotExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(MexcSpotExecutionCodecError::MissingField("account_scope"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(MexcSpotExecutionCodecError::MissingField("instrument"))?;
        require_spot_scope(scope)?;
        require_spot_instrument(instrument)?;
        if request.client_order_id.is_some() && request.exchange_order_id.is_none() {
            return Err(MexcSpotExecutionCodecError::Unsupported(
                "fill lookup by client order ID without exchange order ID",
            ));
        }
        let mut query = vec![
            ("symbol".to_owned(), instrument.venue_symbol.clone()),
            (
                "limit".to_owned(),
                request
                    .limit
                    .clamp(1, MEXC_SPOT_TRADE_PAGE_LIMIT)
                    .to_string(),
            ),
        ];
        if let Some(exchange_order_id) = &request.exchange_order_id {
            query.push(("orderId".to_owned(), exchange_order_id.clone()));
        }
        if let Some(end) = &request.end_time_exclusive {
            query.push((
                "endTime".to_owned(),
                timestamp_milliseconds(end)?.to_string(),
            ));
        }
        if let Some(start_time) = &request.start_time {
            query.push((
                "startTime".to_owned(),
                timestamp_milliseconds(start_time)?.to_string(),
            ));
        }
        Ok(MexcRestCall::new(
            MexcEndpoint::SpotMyTrades,
            MexcHttpMethod::Get,
            query,
            None,
        )?)
    }

    pub fn best_ask(
        instrument: &v1::InstrumentIdentity,
    ) -> Result<MexcRestCall, MexcSpotExecutionCodecError> {
        require_spot_instrument(instrument)?;
        Ok(MexcRestCall::new(
            MexcEndpoint::SpotBookTicker,
            MexcHttpMethod::Get,
            vec![("symbol".to_owned(), instrument.venue_symbol.clone())],
            None,
        )?)
    }
}

fn account_call() -> Result<MexcRestCall, MexcSpotExecutionCodecError> {
    Ok(MexcRestCall::new(
        MexcEndpoint::SpotAccount,
        MexcHttpMethod::Get,
        Vec::<(String, String)>::new(),
        None,
    )?)
}

fn order_call(
    method: MexcHttpMethod,
    instrument: &v1::InstrumentIdentity,
    selector_name: &str,
    selector_value: &str,
) -> Result<MexcRestCall, MexcSpotExecutionCodecError> {
    Ok(MexcRestCall::new(
        MexcEndpoint::SpotOrder,
        method,
        vec![
            ("symbol".to_owned(), instrument.venue_symbol.clone()),
            (selector_name.to_owned(), selector_value.to_owned()),
        ],
        None,
    )?)
}

fn selector_context(
    selector: &v1::OrderSelector,
) -> Result<(&v1::ExecutionAccountScope, &v1::InstrumentIdentity), MexcSpotExecutionCodecError> {
    Ok((
        selector
            .account_scope
            .as_ref()
            .ok_or(MexcSpotExecutionCodecError::MissingField("account_scope"))?,
        selector
            .instrument
            .as_ref()
            .ok_or(MexcSpotExecutionCodecError::MissingField("instrument"))?,
    ))
}

fn selector_parameter(
    selector: &v1::OrderSelector,
) -> Result<(&'static str, &str), MexcSpotExecutionCodecError> {
    match selector
        .order_id
        .as_ref()
        .ok_or(MexcSpotExecutionCodecError::MissingField("order_id"))?
    {
        v1::order_selector::OrderId::ClientOrderId(value) => Ok(("origClientOrderId", value)),
        v1::order_selector::OrderId::ExchangeOrderId(value) => Ok(("orderId", value)),
    }
}

fn require_spot_scope(
    scope: &v1::ExecutionAccountScope,
) -> Result<(), MexcSpotExecutionCodecError> {
    scope.validate_contract()?;
    let account = scope
        .account
        .as_ref()
        .ok_or(MexcSpotExecutionCodecError::MissingField("scope.account"))?;
    if account.venue != v1::ExiVenue::Mexc as i32 {
        return Err(MexcSpotExecutionCodecError::WrongVenue);
    }
    if scope.wallet != v1::WalletKind::Spot as i32 {
        return Err(MexcSpotExecutionCodecError::WrongMarket);
    }
    Ok(())
}

fn require_spot_instrument(
    instrument: &v1::InstrumentIdentity,
) -> Result<(), MexcSpotExecutionCodecError> {
    instrument.validate_contract()?;
    if instrument.venue != v1::ExiVenue::Mexc as i32 {
        return Err(MexcSpotExecutionCodecError::WrongVenue);
    }
    if instrument.market_type != v1::MarketType::Spot as i32 {
        return Err(MexcSpotExecutionCodecError::WrongMarket);
    }
    Ok(())
}

fn order_side(value: i32) -> Result<&'static str, MexcSpotExecutionCodecError> {
    match v1::OrderSide::try_from(value)
        .map_err(|_| MexcSpotExecutionCodecError::Unsupported("unknown order side"))?
    {
        v1::OrderSide::Buy => Ok("BUY"),
        v1::OrderSide::Sell => Ok("SELL"),
        v1::OrderSide::Unspecified => Err(MexcSpotExecutionCodecError::Unsupported(
            "unspecified order side",
        )),
    }
}

fn base_quantity(size: Option<&v1::OrderSize>) -> Result<String, MexcSpotExecutionCodecError> {
    match size
        .and_then(|size| size.size.as_ref())
        .ok_or(MexcSpotExecutionCodecError::MissingField("size"))?
    {
        v1::order_size::Size::BaseQuantity(value) => Ok(format_venue_decimal(value)?),
        v1::order_size::Size::QuoteQuantity(_) => Err(MexcSpotExecutionCodecError::Unsupported(
            "quote-denominated spot market size",
        )),
    }
}

fn timestamp_milliseconds(timestamp: &v1::Timestamp) -> Result<i64, MexcSpotExecutionCodecError> {
    timestamp.validate_contract()?;
    if timestamp.epoch_value < 0 {
        return Err(MexcSpotExecutionCodecError::InvalidTimestamp);
    }
    let unit = v1::TimeUnit::try_from(timestamp.unit)
        .map_err(|_| MexcSpotExecutionCodecError::InvalidTimestamp)?;
    match unit {
        v1::TimeUnit::Nanoseconds => (timestamp.epoch_value % 1_000_000 == 0)
            .then_some(timestamp.epoch_value / 1_000_000)
            .ok_or(MexcSpotExecutionCodecError::InvalidTimestamp),
        v1::TimeUnit::Microseconds => (timestamp.epoch_value % 1_000 == 0)
            .then_some(timestamp.epoch_value / 1_000)
            .ok_or(MexcSpotExecutionCodecError::InvalidTimestamp),
        v1::TimeUnit::Milliseconds => Ok(timestamp.epoch_value),
        v1::TimeUnit::Seconds => timestamp
            .epoch_value
            .checked_mul(1_000)
            .ok_or(MexcSpotExecutionCodecError::InvalidTimestamp),
        v1::TimeUnit::Unspecified => Err(MexcSpotExecutionCodecError::InvalidTimestamp),
    }
}
