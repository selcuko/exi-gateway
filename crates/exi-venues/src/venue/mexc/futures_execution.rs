use super::config::MexcFuturesOrderSettings;
use super::{
    mexc_futures_wire_symbol, MexcEndpoint, MexcHttpMethod, MexcRequestError, MexcRestCall,
    MexcSpotExecutionCodecError,
};
use crate::venue::execution_seam::unsupported_order_type;
use crate::venue::{format_venue_decimal, VenueDecimalError};
use exi_contract::v1;
use exi_contract::ValidateVenueRead;
use exi_contract::{ContractValidationError, ValidateContract};
use serde::Serialize;
use thiserror::Error;

const MEXC_FUTURES_PAGE_LIMIT: u32 = 100;

#[derive(Debug, Error)]
pub enum MexcFuturesExecutionCodecError {
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
    #[error(transparent)]
    Decimal(#[from] VenueDecimalError),
    #[error(transparent)]
    Request(#[from] MexcRequestError),
    #[error(transparent)]
    Spot(#[from] MexcSpotExecutionCodecError),
    #[error("MEXC futures request names another venue")]
    WrongVenue,
    #[error("MEXC futures request names another market or wallet")]
    WrongMarket,
    #[error("MEXC futures does not support this operation: {0}")]
    Unsupported(&'static str),
    #[error("MEXC futures request is missing a required field: {0}")]
    MissingField(&'static str),
    #[error("MEXC futures contract {0} has no size until a futures catalog read states it")]
    UnknownContractSize(String),
    #[error("MEXC futures quantity is not a whole number of {0} contracts")]
    NotWholeContracts(String),
    #[error(transparent)]
    Catalog(#[from] super::catalog::MexcCatalogError),
    #[error("MEXC futures exchange order ID must be an unsigned integer")]
    InvalidExchangeOrderId,
    #[error("MEXC futures position side contradicts the order intent")]
    ContradictoryPositionSide,
    #[error("MEXC futures timestamp must be nonnegative integral milliseconds")]
    InvalidTimestamp,
    #[error("MEXC futures page number must be positive")]
    InvalidPageNumber,
    #[error("MEXC futures request JSON serialization failed")]
    Json(#[from] serde_json::Error),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MexcFuturesOrderPlacementPlan {
    submit: MexcRestCall,
}

impl MexcFuturesOrderPlacementPlan {
    #[must_use]
    pub const fn submit(&self) -> &MexcRestCall {
        &self.submit
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MexcFuturesCancelPlan {
    cancel: MexcRestCall,
    reconcile: MexcRestCall,
}

impl MexcFuturesCancelPlan {
    #[must_use]
    pub const fn cancel(&self) -> &MexcRestCall {
        &self.cancel
    }

    #[must_use]
    pub const fn reconcile(&self) -> &MexcRestCall {
        &self.reconcile
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MexcFuturesPositionPlan {
    positions: MexcRestCall,
    contract_details: MexcRestCall,
    tickers: MexcRestCall,
}

impl MexcFuturesPositionPlan {
    #[must_use]
    pub const fn positions(&self) -> &MexcRestCall {
        &self.positions
    }

    #[must_use]
    pub const fn contract_details(&self) -> &MexcRestCall {
        &self.contract_details
    }

    #[must_use]
    pub const fn tickers(&self) -> &MexcRestCall {
        &self.tickers
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MexcFuturesAccountPlan {
    assets: MexcRestCall,
    positions: MexcFuturesPositionPlan,
}

impl MexcFuturesAccountPlan {
    #[must_use]
    pub const fn assets(&self) -> &MexcRestCall {
        &self.assets
    }

    #[must_use]
    pub const fn positions(&self) -> &MexcFuturesPositionPlan {
        &self.positions
    }
}

#[derive(Debug, Clone, Copy)]
pub struct MexcFuturesExecutionCodec {
    settings: MexcFuturesOrderSettings,
}

impl MexcFuturesExecutionCodec {
    #[must_use]
    pub const fn new(settings: MexcFuturesOrderSettings) -> Self {
        Self { settings }
    }

    pub fn place_order(
        &self,
        request: &v1::PlaceOrderRequest,
    ) -> Result<MexcFuturesOrderPlacementPlan, MexcFuturesExecutionCodecError> {
        request.validate_contract()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        require_futures_scope(scope)?;
        require_futures_instrument(instrument)?;
        validate_position_intent(request.side, request.reduce_only, request.position_side)?;
        if request.margin_side_effect != v1::MarginSideEffect::None as i32 {
            return Err(MexcFuturesExecutionCodecError::Unsupported(
                "margin side effect",
            ));
        }
        // The account's open type is the venue's own setting, so a stated
        // margin mode is one this adapter cannot honour.
        if request.margin_mode != v1::MarginMode::Unspecified as i32 {
            return Err(MexcFuturesExecutionCodecError::Unsupported(
                "explicit margin mode",
            ));
        }

        let order_type = v1::OrderType::try_from(request.order_type)
            .map_err(|_| MexcFuturesExecutionCodecError::Unsupported("unknown order type"))?;
        let (venue_type, price) = match order_type {
            v1::OrderType::Limit => {
                let constraint =
                    v1::OrderExecutionConstraint::try_from(request.execution_constraint.ok_or(
                        MexcFuturesExecutionCodecError::MissingField("execution_constraint"),
                    )?)
                    .map_err(|_| {
                        MexcFuturesExecutionCodecError::Unsupported("unknown execution constraint")
                    })?;
                let venue_type = match constraint {
                    v1::OrderExecutionConstraint::PostOnly => 2,
                    v1::OrderExecutionConstraint::Gtc => 1,
                    v1::OrderExecutionConstraint::Ioc
                    | v1::OrderExecutionConstraint::Fok
                    | v1::OrderExecutionConstraint::Rpi
                    | v1::OrderExecutionConstraint::Gtd
                    | v1::OrderExecutionConstraint::Unspecified => {
                        return Err(MexcFuturesExecutionCodecError::Unsupported(
                            "futures limit constraint",
                        ));
                    }
                };
                (
                    venue_type,
                    Some(format_venue_decimal(request.price.as_ref().ok_or(
                        MexcFuturesExecutionCodecError::MissingField("price"),
                    )?)?),
                )
            }
            v1::OrderType::Market => (5, None),
            unsupported @ (v1::OrderType::OptimalLimitIoc | v1::OrderType::Unspecified) => {
                return Err(MexcFuturesExecutionCodecError::Unsupported(
                    unsupported_order_type(unsupported),
                ));
            }
        };
        let symbol = wire_symbol(instrument)?;
        let body = serde_json::to_string(&FuturesOrderWire {
            symbol: &symbol,
            volume: &contract_volume(&symbol, request.size.as_ref())?,
            side: side_code(request.side, request.reduce_only)?,
            order_type: venue_type,
            open_type: self.settings.open_type().venue_code(),
            external_order_id: &request.client_order_id,
            price: price.as_deref(),
            leverage: self.settings.leverage(),
        })?;
        Ok(MexcFuturesOrderPlacementPlan {
            submit: MexcRestCall::new(
                MexcEndpoint::FuturesOrderSubmit,
                MexcHttpMethod::Post,
                Vec::<(String, String)>::new(),
                Some(body),
            )?,
        })
    }

    /// https://www.mexc.com/api-docs/futures/account-and-trading-endpoints/modify-order-price-quantity
    pub fn edit_order(
        request: &v1::EditOrderRequest,
        exchange_order_id: &str,
    ) -> Result<MexcRestCall, MexcFuturesExecutionCodecError> {
        let instrument = request
            .order
            .as_ref()
            .and_then(|order| order.instrument.as_ref())
            .expect("validated edit instrument");
        let size = v1::OrderSize {
            size: Some(v1::order_size::Size::BaseQuantity(
                request.quantity.clone().expect("validated edit quantity"),
            )),
        };
        let body = serde_json::json!({
            "orderId": exchange_order_id.parse::<u64>()
                .map_err(|_| MexcFuturesExecutionCodecError::InvalidExchangeOrderId)?,
            "price": format_venue_decimal(request.price.as_ref().expect("validated edit price"))?,
            "vol": contract_volume(&wire_symbol(instrument)?, Some(&size))?,
        });
        Ok(MexcRestCall::new(
            MexcEndpoint::FuturesOrderEdit,
            MexcHttpMethod::Post,
            Vec::<(String, String)>::new(),
            Some(body.to_string()),
        )?)
    }

    pub fn cancel_order(
        request: &v1::CancelOrderRequest,
    ) -> Result<MexcFuturesCancelPlan, MexcFuturesExecutionCodecError> {
        request.validate_contract()?;
        let selector = request
            .order
            .as_ref()
            .ok_or(MexcFuturesExecutionCodecError::MissingField("order"))?;
        let scope = required_scope(selector.account_scope.as_ref())?;
        let instrument = required_instrument(selector.instrument.as_ref())?;
        require_futures_scope(scope)?;
        require_futures_instrument(instrument)?;
        let order_id = selector
            .order_id
            .as_ref()
            .ok_or(MexcFuturesExecutionCodecError::MissingField("order_id"))?;
        let symbol = wire_symbol(instrument)?;
        let (endpoint, body, reconcile) = match order_id {
            v1::order_selector::OrderId::ClientOrderId(client_order_id) => (
                MexcEndpoint::FuturesOrderCancelWithExternal,
                serde_json::to_string(&FuturesExternalOrderWire {
                    symbol: &symbol,
                    external_order_id: client_order_id,
                })?,
                order_by_external_call(&symbol, client_order_id)?,
            ),
            v1::order_selector::OrderId::ExchangeOrderId(exchange_order_id) => {
                validate_exchange_order_id(exchange_order_id)?;
                (
                    MexcEndpoint::FuturesOrderCancel,
                    serde_json::to_string(&[exchange_order_id])?,
                    order_by_id_call(exchange_order_id)?,
                )
            }
        };
        Ok(MexcFuturesCancelPlan {
            cancel: MexcRestCall::new(
                endpoint,
                MexcHttpMethod::Post,
                Vec::<(String, String)>::new(),
                Some(body),
            )?,
            reconcile,
        })
    }

    pub fn get_order(
        request: &v1::GetOrderRequest,
    ) -> Result<MexcRestCall, MexcFuturesExecutionCodecError> {
        request.validate_venue_read()?;
        let selector = request
            .order
            .as_ref()
            .ok_or(MexcFuturesExecutionCodecError::MissingField("order"))?;
        let scope = required_scope(selector.account_scope.as_ref())?;
        let instrument = required_instrument(selector.instrument.as_ref())?;
        require_futures_scope(scope)?;
        require_futures_instrument(instrument)?;
        match selector
            .order_id
            .as_ref()
            .ok_or(MexcFuturesExecutionCodecError::MissingField("order_id"))?
        {
            v1::order_selector::OrderId::ClientOrderId(value) => {
                order_by_external_call(&wire_symbol(instrument)?, value)
            }
            v1::order_selector::OrderId::ExchangeOrderId(value) => {
                validate_exchange_order_id(value)?;
                order_by_id_call(value)
            }
        }
    }

    pub fn get_open_orders(
        request: &v1::GetOpenOrdersRequest,
    ) -> Result<MexcRestCall, MexcFuturesExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        require_futures_scope(scope)?;
        // The symbol path segment is optional; without it the venue lists the
        // open orders of every contract.
        let path = match request.instrument.as_ref() {
            Some(instrument) => {
                require_futures_instrument(instrument)?;
                format!(
                    "{}/{}",
                    MexcEndpoint::FuturesOrderOpen.path(),
                    wire_symbol(instrument)?
                )
            }
            None => MexcEndpoint::FuturesOrderOpen.path().to_owned(),
        };
        Ok(MexcRestCall::new_with_path(
            MexcEndpoint::FuturesOrderOpen,
            path,
            MexcHttpMethod::Get,
            [
                ("page_num", "1".to_owned()),
                ("page_size", MEXC_FUTURES_PAGE_LIMIT.to_string()),
            ],
            None,
        )?)
    }

    pub fn cancel_all_orders(
        request: &v1::CancelAllOrdersRequest,
    ) -> Result<MexcRestCall, MexcFuturesExecutionCodecError> {
        request.validate_contract()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        require_futures_scope(scope)?;
        require_futures_instrument(instrument)?;
        Ok(MexcRestCall::new(
            MexcEndpoint::FuturesOrderCancelAll,
            MexcHttpMethod::Post,
            Vec::<(String, String)>::new(),
            Some(serde_json::to_string(&FuturesSymbolWire {
                symbol: &wire_symbol(instrument)?,
            })?),
        )?)
    }

    pub fn get_positions(
        request: &v1::GetPositionsRequest,
    ) -> Result<MexcFuturesPositionPlan, MexcFuturesExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        require_futures_scope(scope)?;
        let query = match &request.instrument {
            Some(instrument) => {
                require_futures_instrument(instrument)?;
                vec![("symbol".to_owned(), wire_symbol(instrument)?)]
            }
            None => Vec::new(),
        };
        Ok(MexcFuturesPositionPlan {
            positions: MexcRestCall::new(
                MexcEndpoint::FuturesPositionOpen,
                MexcHttpMethod::Get,
                query.clone(),
                None,
            )?,
            contract_details: MexcRestCall::new(
                MexcEndpoint::FuturesContractDetail,
                MexcHttpMethod::Get,
                Vec::<(String, String)>::new(),
                None,
            )?,
            tickers: MexcRestCall::new(
                MexcEndpoint::FuturesTicker,
                MexcHttpMethod::Get,
                query,
                None,
            )?,
        })
    }

    pub fn get_balances(
        request: &v1::GetBalancesRequest,
    ) -> Result<MexcRestCall, MexcFuturesExecutionCodecError> {
        request.validate_venue_read()?;
        require_futures_scope(required_scope(request.account_scope.as_ref())?)?;
        match request.assets.as_slice() {
            [asset] => Ok(MexcRestCall::new_with_path(
                MexcEndpoint::FuturesAccountAsset,
                format!("{}/{}", MexcEndpoint::FuturesAccountAsset.path(), asset),
                MexcHttpMethod::Get,
                Vec::<(String, String)>::new(),
                None,
            )?),
            _ => Ok(MexcRestCall::new(
                MexcEndpoint::FuturesAccountAssets,
                MexcHttpMethod::Get,
                Vec::<(String, String)>::new(),
                None,
            )?),
        }
    }

    pub fn get_account_snapshot(
        &self,
        request: &v1::GetAccountSnapshotRequest,
    ) -> Result<MexcFuturesAccountPlan, MexcFuturesExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        require_futures_scope(scope)?;
        let positions_request = v1::GetPositionsRequest {
            context: request.context.clone(),
            account_scope: Some(scope.clone()),
            instrument: None,
        };
        Ok(MexcFuturesAccountPlan {
            assets: MexcRestCall::new(
                MexcEndpoint::FuturesAccountAssets,
                MexcHttpMethod::Get,
                Vec::<(String, String)>::new(),
                None,
            )?,
            positions: Self::get_positions(&positions_request)?,
        })
    }

    pub fn get_fills(
        request: &v1::GetFillsRequest,
    ) -> Result<MexcRestCall, MexcFuturesExecutionCodecError> {
        request.validate_venue_read()?;
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        require_futures_scope(scope)?;
        require_futures_instrument(instrument)?;
        if request.client_order_id.is_some() && request.exchange_order_id.is_none() {
            return Err(MexcFuturesExecutionCodecError::Unsupported(
                "fill lookup by client order ID without exchange order ID",
            ));
        }
        if let Some(exchange_order_id) = &request.exchange_order_id {
            validate_exchange_order_id(exchange_order_id)?;
            return Ok(MexcRestCall::new_with_path(
                MexcEndpoint::FuturesOrderDealDetails,
                format!(
                    "{}/{}",
                    MexcEndpoint::FuturesOrderDealDetails.path(),
                    exchange_order_id
                ),
                MexcHttpMethod::Get,
                Vec::<(String, String)>::new(),
                None,
            )?);
        }
        let mut query = vec![
            ("symbol".to_owned(), wire_symbol(instrument)?),
            ("page_num".to_owned(), "1".to_owned()),
            (
                "page_size".to_owned(),
                request.limit.clamp(1, MEXC_FUTURES_PAGE_LIMIT).to_string(),
            ),
        ];
        if let Some(end) = &request.end_time_exclusive {
            query.push((
                "end_time".to_owned(),
                timestamp_milliseconds(end)?.to_string(),
            ));
        }
        if let Some(start_time) = &request.start_time {
            query.push((
                "start_time".to_owned(),
                timestamp_milliseconds(start_time)?.to_string(),
            ));
        }
        Ok(MexcRestCall::new(
            MexcEndpoint::FuturesOrderDeals,
            MexcHttpMethod::Get,
            query,
            None,
        )?)
    }

    pub fn get_funding_income_page(
        request: &v1::GetFundingIncomeRequest,
        page_num: u32,
    ) -> Result<MexcRestCall, MexcFuturesExecutionCodecError> {
        request.validate_contract()?;
        if page_num == 0 {
            return Err(MexcFuturesExecutionCodecError::InvalidPageNumber);
        }
        let scope = required_scope(request.account_scope.as_ref())?;
        let instrument = required_instrument(request.instrument.as_ref())?;
        require_futures_scope(scope)?;
        require_futures_instrument(instrument)?;
        Ok(MexcRestCall::new(
            MexcEndpoint::FuturesPositionFundingRecords,
            MexcHttpMethod::Get,
            [
                ("symbol", wire_symbol(instrument)?),
                ("page_num", page_num.to_string()),
                ("page_size", MEXC_FUTURES_PAGE_LIMIT.to_string()),
            ],
            None,
        )?)
    }

    pub fn transfer(
        request: &v1::TransferRequest,
    ) -> Result<MexcRestCall, MexcFuturesExecutionCodecError> {
        request.validate_contract()?;
        let account = request
            .account
            .as_ref()
            .ok_or(MexcFuturesExecutionCodecError::MissingField("account"))?;
        if account.venue != v1::ExiVenue::Mexc as i32 {
            return Err(MexcFuturesExecutionCodecError::WrongVenue);
        }
        let source = v1::WalletKind::try_from(request.source_wallet)
            .map_err(|_| MexcFuturesExecutionCodecError::Unsupported("source wallet"))?;
        let destination = v1::WalletKind::try_from(request.destination_wallet)
            .map_err(|_| MexcFuturesExecutionCodecError::Unsupported("destination wallet"))?;
        let (from_account_type, to_account_type) = match (source, destination) {
            (v1::WalletKind::Spot, v1::WalletKind::Futures) => ("SPOT", "FUTURES"),
            (v1::WalletKind::Futures, v1::WalletKind::Spot) => ("FUTURES", "SPOT"),
            _ => {
                return Err(MexcFuturesExecutionCodecError::Unsupported(
                    "wallet transfer pair",
                ));
            }
        };
        let amount = format_venue_decimal(
            request
                .amount
                .as_ref()
                .ok_or(MexcFuturesExecutionCodecError::MissingField("amount"))?,
        )?;
        Ok(MexcRestCall::new(
            MexcEndpoint::SpotCapitalTransfer,
            MexcHttpMethod::Post,
            [
                ("fromAccountType", from_account_type),
                ("toAccountType", to_account_type),
                ("asset", request.asset.as_str()),
                ("amount", amount.as_str()),
            ],
            None,
        )?)
    }

    /// The universal-transfer history holds one transfer by its venue id, on
    /// the same spot wallet surface the transfer itself is sent to. The
    /// request's `asset` is a KuCoin-only field, so nothing else filters here.
    pub fn get_transfer(
        request: &v1::GetTransferRequest,
    ) -> Result<MexcRestCall, MexcFuturesExecutionCodecError> {
        request.validate_contract()?;
        let account = request
            .account
            .as_ref()
            .ok_or(MexcFuturesExecutionCodecError::MissingField("account"))?;
        if account.venue != v1::ExiVenue::Mexc as i32 {
            return Err(MexcFuturesExecutionCodecError::WrongVenue);
        }
        let Some(v1::get_transfer_request::TransferId::ExchangeTransferId(transfer_id)) =
            request.transfer_id.as_ref()
        else {
            return Err(MexcFuturesExecutionCodecError::MissingField("transfer_id"));
        };
        Ok(MexcRestCall::new(
            MexcEndpoint::SpotCapitalTransferByTranId,
            MexcHttpMethod::Get,
            [("tranId", transfer_id.as_str())],
            None,
        )?)
    }
}

#[derive(Serialize)]
struct FuturesOrderWire<'a> {
    symbol: &'a str,
    #[serde(rename = "vol")]
    volume: &'a str,
    side: u8,
    #[serde(rename = "type")]
    order_type: u8,
    #[serde(rename = "openType")]
    open_type: u8,
    #[serde(rename = "externalOid")]
    external_order_id: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    price: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    leverage: Option<u32>,
}

#[derive(Serialize)]
struct FuturesExternalOrderWire<'a> {
    symbol: &'a str,
    #[serde(rename = "externalOid")]
    external_order_id: &'a str,
}

#[derive(Serialize)]
struct FuturesSymbolWire<'a> {
    symbol: &'a str,
}

fn order_by_external_call(
    wire_symbol: &str,
    client_order_id: &str,
) -> Result<MexcRestCall, MexcFuturesExecutionCodecError> {
    Ok(MexcRestCall::new_with_path(
        MexcEndpoint::FuturesOrderByExternal,
        format!(
            "{}/{}/{}",
            MexcEndpoint::FuturesOrderByExternal.path(),
            wire_symbol,
            client_order_id
        ),
        MexcHttpMethod::Get,
        Vec::<(String, String)>::new(),
        None,
    )?)
}

fn order_by_id_call(
    exchange_order_id: &str,
) -> Result<MexcRestCall, MexcFuturesExecutionCodecError> {
    Ok(MexcRestCall::new_with_path(
        MexcEndpoint::FuturesOrderById,
        format!(
            "{}/{}",
            MexcEndpoint::FuturesOrderById.path(),
            exchange_order_id
        ),
        MexcHttpMethod::Get,
        Vec::<(String, String)>::new(),
        None,
    )?)
}

fn required_scope(
    scope: Option<&v1::ExecutionAccountScope>,
) -> Result<&v1::ExecutionAccountScope, MexcFuturesExecutionCodecError> {
    scope.ok_or(MexcFuturesExecutionCodecError::MissingField(
        "account_scope",
    ))
}

fn required_instrument(
    instrument: Option<&v1::InstrumentIdentity>,
) -> Result<&v1::InstrumentIdentity, MexcFuturesExecutionCodecError> {
    instrument.ok_or(MexcFuturesExecutionCodecError::MissingField("instrument"))
}

fn require_futures_scope(
    scope: &v1::ExecutionAccountScope,
) -> Result<(), MexcFuturesExecutionCodecError> {
    scope.validate_contract()?;
    let account = scope
        .account
        .as_ref()
        .ok_or(MexcFuturesExecutionCodecError::MissingField(
            "scope.account",
        ))?;
    if account.venue != v1::ExiVenue::Mexc as i32 {
        return Err(MexcFuturesExecutionCodecError::WrongVenue);
    }
    if scope.wallet != v1::WalletKind::Futures as i32 {
        return Err(MexcFuturesExecutionCodecError::WrongMarket);
    }
    Ok(())
}

fn require_futures_instrument(
    instrument: &v1::InstrumentIdentity,
) -> Result<(), MexcFuturesExecutionCodecError> {
    instrument.validate_contract()?;
    if instrument.venue != v1::ExiVenue::Mexc as i32 {
        return Err(MexcFuturesExecutionCodecError::WrongVenue);
    }
    if instrument.market_type != v1::MarketType::Futures as i32 {
        return Err(MexcFuturesExecutionCodecError::WrongMarket);
    }
    Ok(())
}

fn wire_symbol(
    instrument: &v1::InstrumentIdentity,
) -> Result<String, MexcFuturesExecutionCodecError> {
    mexc_futures_wire_symbol(&instrument.venue_symbol).ok_or(
        MexcFuturesExecutionCodecError::Unsupported("non-USDT futures symbol"),
    )
}

fn validate_exchange_order_id(value: &str) -> Result<(), MexcFuturesExecutionCodecError> {
    if value.is_empty() || !value.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(MexcFuturesExecutionCodecError::InvalidExchangeOrderId);
    }
    Ok(())
}

fn validate_position_intent(
    side: i32,
    reduce_only: bool,
    position_side: i32,
) -> Result<(), MexcFuturesExecutionCodecError> {
    let side = v1::OrderSide::try_from(side)
        .map_err(|_| MexcFuturesExecutionCodecError::Unsupported("unknown order side"))?;
    let supplied = v1::PositionSide::try_from(position_side)
        .map_err(|_| MexcFuturesExecutionCodecError::Unsupported("unknown position side"))?;
    let expected = match (side, reduce_only) {
        (v1::OrderSide::Buy, false) | (v1::OrderSide::Sell, true) => v1::PositionSide::Long,
        (v1::OrderSide::Sell, false) | (v1::OrderSide::Buy, true) => v1::PositionSide::Short,
        (v1::OrderSide::Unspecified, _) => {
            return Err(MexcFuturesExecutionCodecError::Unsupported(
                "unspecified order side",
            ));
        }
    };
    if !matches!(supplied, v1::PositionSide::OneWay) && supplied != expected {
        return Err(MexcFuturesExecutionCodecError::ContradictoryPositionSide);
    }
    Ok(())
}

fn side_code(side: i32, reduce_only: bool) -> Result<u8, MexcFuturesExecutionCodecError> {
    match (
        v1::OrderSide::try_from(side)
            .map_err(|_| MexcFuturesExecutionCodecError::Unsupported("unknown order side"))?,
        reduce_only,
    ) {
        (v1::OrderSide::Buy, false) => Ok(1),
        (v1::OrderSide::Buy, true) => Ok(2),
        (v1::OrderSide::Sell, false) => Ok(3),
        (v1::OrderSide::Sell, true) => Ok(4),
        (v1::OrderSide::Unspecified, _) => Err(MexcFuturesExecutionCodecError::Unsupported(
            "unspecified order side",
        )),
    }
}

/// The contract count MEXC's `vol` takes for a base-unit order size.
fn contract_volume(
    native_symbol: &str,
    size: Option<&v1::OrderSize>,
) -> Result<String, MexcFuturesExecutionCodecError> {
    let base_quantity = match size
        .and_then(|size| size.size.as_ref())
        .ok_or(MexcFuturesExecutionCodecError::MissingField("size"))?
    {
        v1::order_size::Size::BaseQuantity(value) => value,
        v1::order_size::Size::QuoteQuantity(_) => {
            return Err(MexcFuturesExecutionCodecError::Unsupported(
                "quote-denominated futures size",
            ))
        }
    };
    let contract = super::catalog::futures_contract_lookup(native_symbol)?.resolve(
        || super::catalog::MexcCatalogError::from(crate::venue::CatalogNotRead).into(),
        || MexcFuturesExecutionCodecError::UnknownContractSize(native_symbol.to_owned()),
    )?;
    let contracts = contract
        .contracts(base_quantity)
        .map_err(|_| MexcFuturesExecutionCodecError::NotWholeContracts(native_symbol.to_owned()))?;
    Ok(format_venue_decimal(&contracts)?)
}

pub(super) fn timestamp_milliseconds(
    timestamp: &v1::Timestamp,
) -> Result<i64, MexcFuturesExecutionCodecError> {
    timestamp.validate_contract()?;
    if timestamp.epoch_value < 0 {
        return Err(MexcFuturesExecutionCodecError::InvalidTimestamp);
    }
    let unit = v1::TimeUnit::try_from(timestamp.unit)
        .map_err(|_| MexcFuturesExecutionCodecError::InvalidTimestamp)?;
    match unit {
        v1::TimeUnit::Nanoseconds => (timestamp.epoch_value % 1_000_000 == 0)
            .then_some(timestamp.epoch_value / 1_000_000)
            .ok_or(MexcFuturesExecutionCodecError::InvalidTimestamp),
        v1::TimeUnit::Microseconds => (timestamp.epoch_value % 1_000 == 0)
            .then_some(timestamp.epoch_value / 1_000)
            .ok_or(MexcFuturesExecutionCodecError::InvalidTimestamp),
        v1::TimeUnit::Milliseconds => Ok(timestamp.epoch_value),
        v1::TimeUnit::Seconds => timestamp
            .epoch_value
            .checked_mul(1_000)
            .ok_or(MexcFuturesExecutionCodecError::InvalidTimestamp),
        v1::TimeUnit::Unspecified => Err(MexcFuturesExecutionCodecError::InvalidTimestamp),
    }
}
