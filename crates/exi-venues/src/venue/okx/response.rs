use super::catalog::{native_instrument, OkxCatalogError};
use crate::venue::dispatch::{decode_rows, decode_rows_naming};
use crate::venue::language::placement_acknowledgement;
use crate::venue::{
    add_venue_decimals, compare_venue_decimals, format_venue_decimal,
    multiply_decimal_power_of_ten, multiply_venue_decimals, negate_venue_decimal,
    parse_venue_decimal, OrderProvenance, VenueDecimalError, VenueOrderState,
};
use exi_contract::v1;
use exi_contract::ValidateVenueRead;
use exi_contract::{ContractValidationError, ValidateContract};
use serde_json::{Map, Value};
use thiserror::Error;

// OKX public instruments identifies spot zero-fee pairs with fee group 11.
// The authenticated trade-fee endpoint explicitly does not reflect their zero
// rate, so this catalog group is the authoritative exception to its base tier.
const OKX_SPOT_ZERO_FEE_GROUP_ID: &str = "11";

#[derive(Debug, Error)]
pub enum OkxResponseError {
    #[error("OKX response JSON is malformed")]
    Malformed,
    #[error("OKX response failed with code {code}: {message}")]
    Upstream { code: String, message: String },
    #[error("OKX response is missing {0}")]
    Missing(&'static str),
    #[error("OKX response field {field} is unsupported: {value}")]
    Unsupported { field: &'static str, value: String },
    #[error(transparent)]
    Decimal(#[from] VenueDecimalError),
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
    #[error(transparent)]
    Catalog(#[from] OkxCatalogError),
}

pub(super) fn conditional_child_orders(
    scope: &v1::ExecutionAccountScope,
    instrument: &v1::InstrumentIdentity,
    row: &Map<String, Value>,
) -> Result<Vec<v1::OrderReference>, OkxResponseError> {
    let mut ids = Vec::<String>::new();
    let mut add_id = |id: &str| -> Result<(), OkxResponseError> {
        if id.is_empty() || id.trim() != id {
            return Err(OkxResponseError::Malformed);
        }
        if !ids.iter().any(|v| v == id) {
            ids.push(id.to_owned());
        }
        Ok(())
    };
    if let Some(list) = row.get("ordIdList") {
        for id in list.as_array().ok_or(OkxResponseError::Malformed)? {
            add_id(id.as_str().ok_or(OkxResponseError::Malformed)?)?;
        }
    }
    if let Some(value) = row.get("ordId") {
        let value = value.as_str().ok_or(OkxResponseError::Malformed)?;
        if !value.is_empty() {
            for id in value.split(',') {
                add_id(id)?;
            }
        }
    }
    ids.into_iter()
        .map(|id| {
            let order = v1::OrderReference {
                account_scope: Some(scope.clone()),
                instrument: Some(instrument.clone()),
                exchange_order_id: Some(id),
                // OKX applies only the parent's algoClOrdId, not leg client IDs.
                client_order_id: None,
            };
            order.validate_contract()?;
            Ok(order)
        })
        .collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OkxAccountConfiguration {
    pub account_uid: String,
    /// Raw OKX `acctLv`. 1 spot/simple, 2 single-currency (spot and futures)
    /// margin, 3 multi-currency margin, 4 portfolio margin. Levels 3 and 4 are
    /// operator-chosen margin regimes and EXI never rewrites them.
    pub account_level: u8,
    pub futures_mode: bool,
    pub net_position_mode: bool,
    pub trading_enabled: bool,
    pub transfer_enabled: bool,
}

pub struct OkxExecutionResponseDecoder;

pub(super) struct OkxFeeFacts {
    pub commission: v1::ExactDecimal,
    pub commission_asset: String,
    pub rebate: Option<v1::ExactDecimal>,
    pub rebate_asset: Option<String>,
}

impl OkxExecutionResponseDecoder {
    /// What OKX states about the key: its permissions and IP binding. OKX
    /// states no expiry through this read.
    pub fn decode_key_statement(
        body: &[u8],
    ) -> Result<crate::venue::execution_seam::KeyStatement, OkxResponseError> {
        let config = first_data(body)?;
        let perm = config
            .get("perm")
            .and_then(Value::as_str)
            .ok_or(OkxResponseError::Missing("data[0].perm"))?;
        let permissions = perm
            .split(',')
            .filter(|name| !name.is_empty())
            .map(str::to_owned)
            .collect::<Vec<_>>();
        let ip_restricted = config
            .get("ip")
            .and_then(Value::as_str)
            .map(|ips| !ips.is_empty());
        let venue_account_id = config
            .get("uid")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|uid| !uid.is_empty())
            .map(str::to_owned);
        Ok(crate::venue::execution_seam::KeyStatement {
            withdrawals_enabled: Some(permissions.iter().any(|name| name == "withdraw")),
            permissions,
            expires_at_ms: None,
            ip_restricted,
            venue_account_id,
        })
    }

    pub fn decode_account_configuration(
        body: &[u8],
    ) -> Result<OkxAccountConfiguration, OkxResponseError> {
        let row = first_data(body)?;
        let permissions = text(&row, "perm")?
            .split(',')
            .map(str::trim)
            .collect::<Vec<_>>();
        let account_level = account_level(text(&row, "acctLv")?)?;
        // OKX has no transfer-specific API-key scope: the documented "Trade"
        // permission authorises order placement AND funding transfer. One fact.
        let trade_scope = permissions.contains(&"trade");
        Ok(OkxAccountConfiguration {
            account_uid: text(&row, "uid")?.to_owned(),
            account_level,
            // Levels 2, 3 and 4 all carry derivatives; only level 1 cannot.
            futures_mode: account_level != 1,
            // https://www.okx.com/docs-v5/en/#trading-account-rest-api-get-account-configuration
            net_position_mode: match text(&row, "posMode")? {
                "net_mode" => true,
                "long_short_mode" => false,
                value => {
                    return Err(OkxResponseError::Unsupported {
                        field: "posMode",
                        value: value.to_owned(),
                    })
                }
            },
            trading_enabled: trade_scope,
            transfer_enabled: trade_scope,
        })
    }

    pub fn decode_leverage(
        target: &v1::OkxLeverageTarget,
        body: &[u8],
    ) -> Result<u32, OkxResponseError> {
        target.validate_contract()?;
        let instrument = target
            .instrument
            .as_ref()
            .ok_or(OkxResponseError::Missing("instrument"))?;
        let mapping = native_instrument(instrument)?;
        let expected_margin_mode =
            match v1::MarginMode::try_from(target.margin_mode).map_err(|_| {
                OkxResponseError::Unsupported {
                    field: "margin_mode",
                    value: target.margin_mode.to_string(),
                }
            })? {
                v1::MarginMode::Cross => "cross",
                v1::MarginMode::Isolated => "isolated",
                other => {
                    return Err(OkxResponseError::Unsupported {
                        field: "margin_mode",
                        value: (other as i32).to_string(),
                    });
                }
            };
        let mut matched = None;
        for value in data(body)? {
            let row = object(&value)?;
            if text(row, "instId")? != mapping.native_instrument_id
                || text(row, "mgnMode")? != expected_margin_mode
            {
                continue;
            }
            let leverage_token = text(row, "lever")?;
            let leverage =
                leverage_token
                    .parse::<u32>()
                    .map_err(|_| OkxResponseError::Unsupported {
                        field: "lever",
                        value: leverage_token.to_owned(),
                    })?;
            if leverage == 0 || matched.replace(leverage).is_some() {
                return Err(OkxResponseError::Unsupported {
                    field: "leverage-info",
                    value: "duplicate or zero exact leverage".to_owned(),
                });
            }
        }
        matched.ok_or(OkxResponseError::Missing("leverage-info[instId,mgnMode]"))
    }

    /// Decodes an OKX placement acknowledgement.
    ///
    /// OKX answers a placement with the order's venue id and states no order
    /// state and no execution facts, so the answer is an acknowledgement; the
    /// order's state follows on the private stream or an order read.
    pub fn decode_order_acknowledgement(
        request: &v1::PlaceOrderRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::OrderAcknowledgement, OkxResponseError> {
        request.validate_contract()?;
        let row = first_data(body)?;
        ensure_item_success(&row)?;
        Self::decode_placement_item(
            request,
            &row,
            Some(response_source_timestamp(body)?),
            observed_at_ms,
        )
    }

    pub(super) fn decode_placement_item(
        request: &v1::PlaceOrderRequest,
        row: &Map<String, Value>,
        source_time: Option<v1::Timestamp>,
        observed_at_ms: i64,
    ) -> Result<v1::OrderAcknowledgement, OkxResponseError> {
        ensure_item_success(row)?;
        let client_order_id =
            nonempty(row, "clOrdId")?.ok_or(OkxResponseError::Missing("clOrdId"))?;
        if client_order_id != request.client_order_id {
            return Err(OkxResponseError::Malformed);
        }
        Ok(placement_acknowledgement(
            request,
            client_order_id.to_owned(),
            text(row, "ordId")?.to_owned(),
            None,
            source_time,
            observed_at_ms,
        )?)
    }

    /// Validates an OKX cancel acknowledgement.
    ///
    /// OKX answers a cancel with the order's ids and its own result code, and
    /// reports neither the order's state nor a time for the terminal state. A
    /// terminal order fact requires a `terminal_at` of the venue's own time, so
    /// this response cannot become one without inventing it. The
    /// acknowledgement is therefore only validated, and EXI confirms the
    /// cancellation with a bounded order read, which reports the state, the
    /// executed quantities and the order's own update time.
    pub fn decode_cancel_order(
        request: &v1::CancelOrderRequest,
        body: &[u8],
        _observed_at_ms: i64,
    ) -> Result<(), OkxResponseError> {
        request.validate_contract()?;
        let row = first_data(body)?;
        ensure_item_success(&row)?;
        let selector = request
            .order
            .as_ref()
            .ok_or(OkxResponseError::Missing("order"))?;
        let acknowledged_client_order_id = nonempty(&row, "clOrdId")?;
        let expected_client_order_id = selector_client_id(selector);
        if acknowledged_client_order_id
            .zip(expected_client_order_id)
            .is_some_and(|(acknowledged, expected)| acknowledged != expected)
        {
            return Err(OkxResponseError::Unsupported {
                field: "clOrdId",
                value: "cancel acknowledgement names another order".to_owned(),
            });
        }
        let exchange_order_id = nonempty(&row, "ordId")?;
        let expected_exchange_order_id = match selector.order_id.as_ref() {
            Some(v1::order_selector::OrderId::ExchangeOrderId(value)) => Some(value.as_str()),
            Some(v1::order_selector::OrderId::ClientOrderId(_)) | None => None,
        };
        if expected_exchange_order_id.is_some_and(|expected| Some(expected) != exchange_order_id) {
            return Err(OkxResponseError::Unsupported {
                field: "ordId",
                value: "cancel acknowledgement names another order".to_owned(),
            });
        }
        Ok(())
    }

    pub fn decode_order_response(
        request: &v1::GetOrderRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::OrderRecord, OkxResponseError> {
        request.validate_venue_read()?;
        let selector = request
            .order
            .as_ref()
            .ok_or(OkxResponseError::Missing("order"))?;
        let scope = selector
            .account_scope
            .as_ref()
            .ok_or(OkxResponseError::Missing("account_scope"))?;
        Self::decode_order(
            scope,
            selector.instrument.as_ref(),
            &first_data(body)?,
            observed_at_ms,
        )
    }

    pub fn decode_order_margin_mode(body: &[u8]) -> Result<v1::MarginMode, OkxResponseError> {
        match text(&first_data(body)?, "tdMode")? {
            "cash" => Ok(v1::MarginMode::Unspecified),
            "cross" => Ok(v1::MarginMode::Cross),
            "isolated" => Ok(v1::MarginMode::Isolated),
            value => Err(OkxResponseError::Unsupported {
                field: "tdMode",
                value: value.to_owned(),
            }),
        }
    }

    pub fn decode_order(
        scope: &v1::ExecutionAccountScope,
        expected: Option<&v1::InstrumentIdentity>,
        row: &Map<String, Value>,
        observed_at_ms: i64,
    ) -> Result<v1::OrderRecord, OkxResponseError> {
        validate_order_fee_fields(row)?;
        let instrument = resolve_instrument(row, expected)?;
        let mapping = native_instrument(&instrument)?;
        let client_order_id = nonempty(row, "clOrdId")?;
        let order_type = order_type(text(row, "ordType")?)?;
        let original_size = order_size(
            row,
            instrument.market_type,
            order_type,
            &mapping,
            decimal(row, "sz")?,
        )?;
        let executed_quantity = mapping.base_quantity(&decimal(row, "accFillSz")?)?;
        let cumulative_quote_quantity = derived_cumulative_quote(&executed_quantity);
        let position_side = order_position_side(instrument.market_type, nonempty(row, "posSide")?)?;
        let (price, execution_constraint) = match order_type {
            v1::OrderType::Limit => (
                Some(decimal(row, "px")?),
                Some(order_constraint(text(row, "ordType")?)? as i32),
            ),
            v1::OrderType::Market => (None, None),
            v1::OrderType::OptimalLimitIoc => (None, None),
            v1::OrderType::Unspecified => unreachable!(),
        };
        let venue_status = text(row, "state")?;
        let state = order_state(venue_status)?;
        let order_update_ms = i64_text(row, "uTime")?;
        let mut record = v1::OrderRecord {
            order: Some(order_reference(
                scope,
                &instrument,
                client_order_id,
                Some(text(row, "ordId")?),
            )),
            side: Some(side(text(row, "side")?)? as i32),
            order_type: Some(order_type as i32),
            original_size: Some(original_size),
            price,
            execution_constraint,
            executed_quantity: Some(executed_quantity.clone()),
            cumulative_quote_quantity_origin: cumulative_quote_quantity
                .is_some()
                .then_some(v1::ValueOrigin::Derived as i32),
            cumulative_quote_quantity,
            position_side: position_side.map(|(side, _)| side as i32),
            position_side_origin: position_side.map(|(_, origin)| origin as i32),
            reduce_only: optional_bool_text(row, "reduceOnly")?,
            source_time: Some(timestamp(
                order_update_ms,
                v1::TimestampKind::SourceTransaction,
            )),
            ..Default::default()
        };
        OrderProvenance::new(
            state,
            venue_status,
            timestamp(observed_at_ms, v1::TimestampKind::Producer),
        )
        .with_venue_cumulative_filled_quantity(executed_quantity)
        .with_terminal_at(timestamp(order_update_ms, v1::TimestampKind::SourceEvent))
        .apply(&mut record)?;
        Ok(record)
    }

    pub fn decode_open_orders(
        request: &v1::GetOpenOrdersRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::OrderRecordBatch, OkxResponseError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(OkxResponseError::Missing("account_scope"))?;
        let rows = data(body)?;
        // Every row the venue lists is an order or a refused row. An order
        // with no client order id, or with one in no registered space, is an
        // order like any other; the core attributes its namespace.
        // Each row states its instrument before its fields decode, so a
        // refusal after that point names the instrument the row states.
        let (mut orders, refused_rows) = decode_rows_naming(
            &rows,
            |value| -> (Option<v1::InstrumentIdentity>, Result<_, OkxResponseError>) {
                let mut instrument = None;
                let decoded = (|| {
                    let row = object(value)?;
                    let resolved = resolve_instrument(row, request.instrument.as_ref())?;
                    instrument = Some(resolved.clone());
                    let order = Self::decode_order(scope, Some(&resolved), row, observed_at_ms)?;
                    order.validate_contract()?;
                    Ok(Some(order))
                })();
                (instrument, decoded)
            },
        );
        orders.sort_by(|left, right| {
            left.source_time
                .as_ref()
                .map(|time| time.epoch_value)
                .cmp(&right.source_time.as_ref().map(|time| time.epoch_value))
        });
        let batch = v1::OrderRecordBatch {
            orders,
            observed_at: Some(timestamp(observed_at_ms, v1::TimestampKind::Producer)),

            freshness: None,
            refused_rows,
        };
        Ok(batch)
    }

    pub fn decode_open_order_selectors(
        request: &v1::GetOpenOrdersRequest,
        body: &[u8],
    ) -> Result<Vec<v1::OrderSelector>, OkxResponseError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(OkxResponseError::Missing("account_scope"))?;
        data(body)?
            .into_iter()
            .map(|value| {
                let row = object(&value)?;
                let instrument = resolve_instrument(row, request.instrument.as_ref())?;
                let exchange_order_id = nonempty(row, "ordId")?
                    .ok_or(OkxResponseError::Missing("ordId"))?
                    .to_owned();
                Ok(v1::OrderSelector {
                    account_scope: Some(scope.clone()),
                    instrument: Some(instrument),
                    order_id: Some(v1::order_selector::OrderId::ExchangeOrderId(
                        exchange_order_id,
                    )),
                })
            })
            .collect()
    }

    pub fn decode_balances(
        request: &v1::GetBalancesRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::BalanceBatch, OkxResponseError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(OkxResponseError::Missing("account_scope"))?;
        let wallet =
            v1::WalletKind::try_from(scope.wallet).map_err(|_| OkxResponseError::Unsupported {
                field: "wallet",
                value: scope.wallet.to_string(),
            })?;
        let (mut balances, refused_rows) = match wallet {
            v1::WalletKind::Unified => {
                let account = first_data(body)?;
                balance_rows(
                    array(&account, "details")?,
                    &request.assets,
                    unified_balance,
                )
            }
            v1::WalletKind::Funding => balance_rows(&data(body)?, &request.assets, funding_balance),
            _ => {
                return Err(OkxResponseError::Unsupported {
                    field: "wallet",
                    value: scope.wallet.to_string(),
                });
            }
        };
        balances.sort_by(|left, right| left.asset.cmp(&right.asset));
        let batch = v1::BalanceBatch {
            account_scope: Some(scope.clone()),
            observed_at: Some(timestamp(observed_at_ms, v1::TimestampKind::Producer)),
            balances,

            freshness: None,
            refused_rows,
        };
        Ok(batch)
    }

    pub fn decode_account_snapshot(
        request: &v1::GetAccountSnapshotRequest,
        body: &[u8],
        permissions: v1::AccountPermissions,
        observed_at_ms: i64,
    ) -> Result<v1::AccountSnapshot, OkxResponseError> {
        request.validate_venue_read()?;
        permissions.validate_contract()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(OkxResponseError::Missing("account_scope"))?;
        let account = first_data(body)?;
        let (balances, refused_rows) =
            balance_rows(array(&account, "details")?, &[], unified_balance);
        let snapshot = v1::AccountSnapshot {
            account_scope: Some(scope.clone()),
            observed_at: Some(timestamp(observed_at_ms, v1::TimestampKind::Producer)),
            permissions: Some(permissions),
            totals: Some(v1::AccountTotals {
                multi_assets_margin: None,
                asset: None,
                // OKX states no account wallet balance; `totalEq` is equity.
                wallet_balance: None,
                available_balance: optional_decimal(&account, "availEq")?,
                unrealized_profit: optional_decimal(&account, "upl")?,
                margin_balance: optional_decimal(&account, "adjEq")?,
                initial_margin: optional_decimal(&account, "imr")?,
                maintenance_margin: optional_decimal(&account, "mmr")?,
                // `mgnRatio` is equity over maintenance margin, not the contract's ratio.
                margin_ratio: None,
            }),
            balances,
            positions: Vec::new(),
            source_update_time: Some(timestamp(
                i64_text(&account, "uTime")?,
                v1::TimestampKind::SourceTransaction,
            )),

            freshness: None,

            snapshot_time: None,
            refused_rows,
        };
        Ok(snapshot)
    }

    pub fn decode_positions(
        request: &v1::GetPositionsRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::PositionBatch, OkxResponseError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(OkxResponseError::Missing("account_scope"))?;
        let rows = data(body)?;
        let (positions, refused_rows) = decode_rows_naming(
            &rows,
            |value| -> (Option<v1::InstrumentIdentity>, Result<_, OkxResponseError>) {
                let mut instrument = None;
                let decoded = (|| {
                    let row = object(value)?;
                    let resolved = resolve_instrument(row, request.instrument.as_ref())?;
                    let mapping = native_instrument(&resolved)?;
                    instrument = Some(resolved.clone());
                    let quantity = mapping.base_quantity(&decimal(row, "pos")?)?;
                    if decimal_is_zero(&quantity) {
                        return Ok(None);
                    }
                    let side = position_side(text(row, "posSide")?)?;
                    Ok(Some(position_record(row, resolved, side, quantity)?))
                })();
                (instrument, decoded)
            },
        );
        let batch = v1::PositionBatch {
            account_scope: Some(scope.clone()),
            observed_at: Some(timestamp(observed_at_ms, v1::TimestampKind::Producer)),
            positions,

            freshness: None,
            refused_rows,
        };
        Ok(batch)
    }

    pub fn decode_fills(
        request: &v1::GetFillsRequest,
        body: &[u8],
    ) -> Result<v1::FillBatch, OkxResponseError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(OkxResponseError::Missing("account_scope"))?;
        let expected = request
            .instrument
            .as_ref()
            .ok_or(OkxResponseError::Missing("instrument"))?;
        let mapping = native_instrument(expected)?;
        let rows = data(body)?;
        // The read names one instrument, and each row it refuses states it.
        let (mut fills, refused_rows) = decode_rows_naming(
            &rows,
            |value| -> (Option<v1::InstrumentIdentity>, Result<_, OkxResponseError>) {
                let decoded = (|| {
                    let row = object(value)?;
                    if text(row, "instId")? != mapping.native_instrument_id {
                        return Ok(None);
                    }
                    let quantity = mapping.base_quantity(&decimal(row, "fillSz")?)?;
                    let price = decimal(row, "fillPx")?;
                    let quote_quantity = multiply_venue_decimals(&quantity, &price)?;
                    let fee = signed_fill_fee_fields(row, "fee", "feeCcy")?;
                    let (realized_pnl, realized_pnl_asset) = match &mapping.settlement_asset {
                        Some(asset) => (Some(decimal(row, "fillPnl")?), Some(asset.clone())),
                        None => (None, None),
                    };
                    let is_maker = nonempty(row, "execType")?
                        .map(execution_liquidity)
                        .transpose()?;
                    // An order placed without a client order id states an empty
                    // `clOrdId`; its fills are foreign.
                    let client_order_id = nonempty(row, "clOrdId")?;
                    let fill = v1::FillRecord {
                        instrument: Some(expected.clone()),
                        client_order_id: client_order_id.unwrap_or_default().to_owned(),
                        exchange_order_id: text(row, "ordId")?.to_owned(),
                        trade_id: text(row, "tradeId")?.to_owned(),
                        side: side(text(row, "side")?)? as i32,
                        price: Some(price),
                        quantity: Some(quantity),
                        quote_quantity: Some(quote_quantity),
                        // OKX states no quote quantity for a fill.
                        quote_quantity_origin: v1::ValueOrigin::Derived as i32,
                        commission: Some(fee.commission),
                        commission_asset: fee.commission_asset,
                        is_maker,
                        is_maker_origin: is_maker.map(|_| v1::ValueOrigin::Venue as i32),
                        transact_time: Some(timestamp(
                            i64_text(row, "fillTime")?,
                            v1::TimestampKind::SourceTransaction,
                        )),
                        rebate: fee.rebate,
                        rebate_asset: fee.rebate_asset,
                        realized_pnl,
                        realized_pnl_asset,

                        namespace: client_order_id.is_none().then(|| "foreign".to_owned()),
                        native_execution_type: None,
                        forced_cause: None,
                        position_side: None,
                    };
                    fill.validate_contract()?;
                    Ok(Some(fill))
                })();
                (Some(expected.clone()), decoded)
            },
        );
        fills.sort_by(|left, right| {
            left.transact_time
                .as_ref()
                .map(|time| time.epoch_value)
                .cmp(&right.transact_time.as_ref().map(|time| time.epoch_value))
                .then_with(|| left.trade_id.cmp(&right.trade_id))
        });
        let batch = v1::FillBatch {
            native_entries: Vec::new(),
            native_entries_only: false,

            account_scope: Some(scope.clone()),
            fills,

            freshness: None,
            refused_rows,
        };
        Ok(batch)
    }

    pub fn decode_funding_income_page(
        request: &v1::GetFundingIncomeRequest,
        body: &[u8],
    ) -> Result<v1::FundingIncomeBatch, OkxResponseError> {
        request.validate_contract()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(OkxResponseError::Missing("account_scope"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(OkxResponseError::Missing("instrument"))?;
        let mapping = native_instrument(instrument)?;
        let start_ms = timestamp_to_milliseconds(
            request
                .start_time
                .as_ref()
                .ok_or(OkxResponseError::Missing("start_time"))?,
        )?;
        let end_ms = timestamp_to_milliseconds(
            request
                .end_time_inclusive
                .as_ref()
                .ok_or(OkxResponseError::Missing("end_time_inclusive"))?,
        )?;
        let rows = data(body)?;
        let (mut records, refused_rows) =
            decode_rows(&rows, |value| -> Result<_, OkxResponseError> {
                let row = object(value)?;
                if text(row, "instId")? != mapping.native_instrument_id {
                    return Ok(None);
                }
                let transact_ms = i64_text(row, "ts")?;
                if !(start_ms..=end_ms).contains(&transact_ms) {
                    return Ok(None);
                }
                let sub_type = text(row, "subType")?;
                if !matches!(sub_type, "173" | "174") {
                    return Err(OkxResponseError::Unsupported {
                        field: "subType",
                        value: sub_type.to_owned(),
                    });
                }
                let record = v1::FundingIncomeRecord {
                    instrument: Some(instrument.clone()),
                    income_type: "FUNDING_FEE".to_owned(),
                    income: Some(decimal(row, "pnl")?),
                    asset: text(row, "ccy")?.to_owned(),
                    transact_time: Some(timestamp(
                        transact_ms,
                        v1::TimestampKind::SourceTransaction,
                    )),
                    transaction_id: text(row, "billId")?.to_owned(),

                    namespace: None,
                    position_side: None,
                    position_side_origin: None,
                    settlement_position_quantity: None,
                    settlement_side_rate: None,
                    native_trade_price: None,
                    native_side: None,
                };
                record.validate_contract()?;
                Ok(Some(record))
            });
        records.sort_by(|left, right| {
            left.transact_time
                .as_ref()
                .map(|time| time.epoch_value)
                .cmp(&right.transact_time.as_ref().map(|time| time.epoch_value))
                .then_with(|| left.transaction_id.cmp(&right.transaction_id))
        });
        let batch = v1::FundingIncomeBatch {
            account_scope: Some(scope.clone()),
            records,
            refused_rows,
        };
        Ok(batch)
    }

    pub fn decode_fee_rates(
        request: &v1::GetFeeRatesRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::FeeRateSnapshot, OkxResponseError> {
        request.validate_venue_read()?;
        let scope = request
            .account_scope
            .as_ref()
            .ok_or(OkxResponseError::Missing("account_scope"))?;
        let instrument = request
            .instrument
            .as_ref()
            .ok_or(OkxResponseError::Missing("instrument"))?;
        let row = first_data(body)?;
        let mapping = native_instrument(instrument)?;
        let expected_instrument_type = match v1::MarketType::try_from(instrument.market_type) {
            Ok(v1::MarketType::Spot) => "SPOT",
            Ok(v1::MarketType::Futures) => "SWAP",
            _ => {
                return Err(OkxResponseError::Unsupported {
                    field: "instrument.market_type",
                    value: instrument.market_type.to_string(),
                });
            }
        };
        if text(&row, "instType")? != expected_instrument_type {
            return Err(OkxResponseError::Unsupported {
                field: "instType",
                value: text(&row, "instType")?.to_owned(),
            });
        }
        let ((maker_fee, maker_rebate), (taker_fee, taker_rebate)) =
            fee_rates_for_group(&row, expected_instrument_type, &mapping.fee_group_id)?;
        let snapshot = v1::FeeRateSnapshot {
            account_scope: Some(scope.clone()),
            instrument: Some(instrument.clone()),
            maker_fee_bps: Some(maker_fee),
            taker_fee_bps: Some(taker_fee),
            observed_at: Some(timestamp(observed_at_ms, v1::TimestampKind::Producer)),
            maker_rebate_bps: maker_rebate,
            taker_rebate_bps: taker_rebate,
        };
        snapshot.validate_contract()?;
        Ok(snapshot)
    }

    pub fn decode_transfer(
        request: &v1::TransferRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::TransferRecord, OkxResponseError> {
        request.validate_contract()?;
        // The asset-transfer surface carries no per-item sCode; the envelope code plus
        // the economic-identity comparison below is the whole acceptance evidence.
        let row = first_data(body)?;
        let transfer_id = text(&row, "transId")?;
        if transfer_id.trim().is_empty() {
            return Err(OkxResponseError::Missing("transId"));
        }
        let (source, destination) = transfer_wallets(text(&row, "from")?, text(&row, "to")?)?;
        let amount = decimal(&row, "amt")?;
        let mutation = request
            .mutation
            .as_ref()
            .ok_or(OkxResponseError::Missing("mutation"))?;
        if source as i32 != request.source_wallet
            || destination as i32 != request.destination_wallet
            || text(&row, "ccy")? != request.asset
            || text(&row, "clientId")? != super::execution::transfer_client_id(&mutation.command_id)
            || compare_venue_decimals(
                &amount,
                request
                    .amount
                    .as_ref()
                    .ok_or(OkxResponseError::Missing("amount"))?,
            )? != std::cmp::Ordering::Equal
        {
            return Err(OkxResponseError::Unsupported {
                field: "transfer acknowledgement economic identity",
                value: "response differs from original request".to_owned(),
            });
        }
        Ok(v1::TransferRecord {
            account: request.account.clone(),
            source_wallet: request.source_wallet,
            destination_wallet: request.destination_wallet,
            asset: request.asset.clone(),
            amount: request.amount.clone(),
            exchange_transfer_id: Some(transfer_id.to_owned()),
            // The acknowledgement states no status; the transfer-state read does.
            status: None,
            update_time: Some(timestamp(observed_at_ms, v1::TimestampKind::Producer)),
            mutation: None,

            namespace: None,
        })
    }

    /// One transfer read by its venue id.
    pub fn decode_transfer_by_id(
        request: &v1::GetTransferRequest,
        body: &[u8],
        observed_at_ms: i64,
    ) -> Result<v1::TransferRecord, OkxResponseError> {
        request.validate_contract()?;
        let row = first_data(body)?;
        let transfer_id = text(&row, "transId")?;
        if request.transfer_id
            != Some(v1::get_transfer_request::TransferId::ExchangeTransferId(
                transfer_id.to_owned(),
            ))
        {
            return Err(OkxResponseError::Unsupported {
                field: "transId",
                value: transfer_id.to_owned(),
            });
        }
        let (source, destination) = transfer_wallets(text(&row, "from")?, text(&row, "to")?)?;
        let record = v1::TransferRecord {
            account: request.account.clone(),
            source_wallet: source as i32,
            destination_wallet: destination as i32,
            asset: text(&row, "ccy")?.to_owned(),
            amount: Some(decimal(&row, "amt")?),
            exchange_transfer_id: Some(transfer_id.to_owned()),
            status: transfer_status(text(&row, "state")?).map(|status| status as i32),
            update_time: Some(timestamp(observed_at_ms, v1::TimestampKind::Producer)),
            mutation: None,

            namespace: None,
        };
        record.validate_contract()?;
        Ok(record)
    }

    pub fn decode_external_transfers(
        request: &v1::GetExternalTransfersRequest,
        kind: v1::ExternalTransferKind,
        body: &[u8],
    ) -> Result<(Vec<v1::ExternalTransferRecord>, Vec<v1::RowRefusal>), OkxResponseError> {
        request.validate_contract()?;
        let account = request
            .account
            .as_ref()
            .ok_or(OkxResponseError::Missing("account"))?;
        let rows = data(body)?;
        let (mut transfers, refused_rows) =
            decode_rows(&rows, |value| -> Result<_, OkxResponseError> {
                let row = object(value)?;
                let source_status = text(row, "state")?.to_owned();
                let status = external_transfer_status(kind, &source_status)?;
                let exchange_transfer_id = match kind {
                    v1::ExternalTransferKind::Deposit => text(row, "depId")?,
                    v1::ExternalTransferKind::Withdrawal => text(row, "wdId")?,
                    v1::ExternalTransferKind::Unspecified => unreachable!(),
                };
                if exchange_transfer_id.trim().is_empty() {
                    return Err(OkxResponseError::Missing("depId/wdId"));
                }
                let (fee, fee_asset) = match kind {
                    v1::ExternalTransferKind::Deposit => (None, None),
                    v1::ExternalTransferKind::Withdrawal => {
                        if let Some(token) = nonempty(row, "fee")? {
                            let fee = decimal_token(token)?;
                            if format_venue_decimal(&fee)?.starts_with('-') {
                                return Err(OkxResponseError::Unsupported {
                                    field: "fee",
                                    value: token.to_owned(),
                                });
                            }
                            (Some(fee), Some(text(row, "ccy")?.to_owned()))
                        } else {
                            (None, None)
                        }
                    }
                    v1::ExternalTransferKind::Unspecified => unreachable!(),
                };
                let transfer = v1::ExternalTransferRecord {
                    account: Some(account.clone()),
                    kind: kind as i32,
                    asset: text(row, "ccy")?.to_owned(),
                    amount: Some(decimal(row, "amt")?),
                    status: status.map(|status| status as i32),
                    source_status,
                    transaction_id: nonempty(row, "txId")?.map(ToOwned::to_owned),
                    network: nonempty(row, "chain")?.map(ToOwned::to_owned),
                    address: nonempty(row, "to")?.map(ToOwned::to_owned),
                    update_time: Some(timestamp(
                        transfer_time_ms(row)?,
                        v1::TimestampKind::SourceTransaction,
                    )),
                    exchange_transfer_id: Some(exchange_transfer_id.to_owned()),
                    fee,
                    fee_asset,

                    namespace: None,
                };
                transfer.validate_contract()?;
                Ok(Some(transfer))
            });
        transfers.sort_by(|left, right| {
            left.update_time
                .as_ref()
                .map(|time| time.epoch_value)
                .cmp(&right.update_time.as_ref().map(|time| time.epoch_value))
                .then_with(|| left.transaction_id.cmp(&right.transaction_id))
        });
        Ok((transfers, refused_rows))
    }

    pub fn continuation_id(
        body: &[u8],
        field: &'static str,
    ) -> Result<Option<String>, OkxResponseError> {
        let rows = data(body)?;
        rows.last()
            .map(|value| text(object(value)?, field).map(ToOwned::to_owned))
            .transpose()
    }

    pub fn row_count(body: &[u8]) -> Result<usize, OkxResponseError> {
        data(body).map(|rows| rows.len())
    }
}

fn data(body: &[u8]) -> Result<Vec<Value>, OkxResponseError> {
    let root: Value = serde_json::from_slice(body).map_err(|_| OkxResponseError::Malformed)?;
    let root = root.as_object().ok_or(OkxResponseError::Malformed)?;
    let code = text(root, "code")?;
    if code != "0" {
        return Err(OkxResponseError::Upstream {
            code: code.to_owned(),
            message: root
                .get("msg")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned(),
        });
    }
    root.get("data")
        .and_then(Value::as_array)
        .cloned()
        .ok_or(OkxResponseError::Missing("data"))
}

fn first_data(body: &[u8]) -> Result<Map<String, Value>, OkxResponseError> {
    data(body)?
        .into_iter()
        .next()
        .ok_or(OkxResponseError::Missing("data[0]"))
        .and_then(|value| {
            value
                .as_object()
                .cloned()
                .ok_or(OkxResponseError::Malformed)
        })
}

fn ensure_item_success(row: &Map<String, Value>) -> Result<(), OkxResponseError> {
    let code = nonempty(row, "sCode")?.ok_or(OkxResponseError::Missing("sCode"))?;
    if code == "0" {
        return Ok(());
    }
    Err(OkxResponseError::Upstream {
        code: code.to_owned(),
        message: row
            .get("sMsg")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned(),
    })
}

fn exact_fee_group<'a>(
    row: &'a Map<String, Value>,
    expected_group_id: &str,
) -> Result<&'a Map<String, Value>, OkxResponseError> {
    let mut matched = None;
    for value in array(row, "feeGroup")? {
        let group = object(value)?;
        if text(group, "groupId")? != expected_group_id {
            continue;
        }
        if matched.replace(group).is_some() {
            return Err(OkxResponseError::Unsupported {
                field: "feeGroup.groupId",
                value: expected_group_id.to_owned(),
            });
        }
    }
    matched.ok_or(OkxResponseError::Missing("feeGroup[groupId]"))
}

type FeeRateFacts = (v1::ExactDecimal, Option<v1::ExactDecimal>);

fn fee_rates_for_group(
    row: &Map<String, Value>,
    instrument_type: &str,
    group_id: &str,
) -> Result<(FeeRateFacts, FeeRateFacts), OkxResponseError> {
    if instrument_type == "SPOT" && group_id == OKX_SPOT_ZERO_FEE_GROUP_ID {
        return Ok(((decimal_token("0")?, None), (decimal_token("0")?, None)));
    }
    let fee_group = exact_fee_group(row, group_id)?;
    Ok((
        fee_rate_bps(text(fee_group, "maker")?)?,
        fee_rate_bps(text(fee_group, "taker")?)?,
    ))
}

pub(super) fn resolve_instrument(
    row: &Map<String, Value>,
    expected: Option<&v1::InstrumentIdentity>,
) -> Result<v1::InstrumentIdentity, OkxResponseError> {
    let market = match text(row, "instType")? {
        "SPOT" => v1::MarketType::Spot,
        "SWAP" => v1::MarketType::Futures,
        value => {
            return Err(OkxResponseError::Unsupported {
                field: "instType",
                value: value.to_owned(),
            })
        }
    };
    if let Some(expected) = expected {
        let mapping = native_instrument(expected)?;
        if text(row, "instId")? != mapping.native_instrument_id {
            return Err(OkxResponseError::Unsupported {
                field: "instId",
                value: text(row, "instId")?.to_owned(),
            });
        }
        if market as i32 != expected.market_type {
            return Err(OkxResponseError::Unsupported {
                field: "instType",
                value: text(row, "instType")?.to_owned(),
            });
        }
        return Ok(expected.clone());
    }
    let native = text(row, "instId")?;
    let mapping = super::catalog::native_lookup(market, native)?.resolve(
        || super::OkxCatalogError::from(crate::venue::CatalogNotRead).into(),
        || OkxResponseError::Missing("catalog instrument"),
    )?;
    Ok(v1::InstrumentIdentity {
        instrument_id: exi_contract::format_instrument_id(
            v1::ExiVenue::Okx,
            market,
            &mapping.canonical_symbol,
        ),
        venue: v1::ExiVenue::Okx as i32,
        market_type: market as i32,
        venue_symbol: mapping.canonical_symbol.clone(),
    })
}

/// Balance rows naming a requested asset, each decoded on its own. An empty
/// `assets` keeps every row.
fn balance_rows(
    rows: &[Value],
    assets: &[String],
    decode: fn(&Map<String, Value>) -> Result<v1::BalanceRecord, OkxResponseError>,
) -> (Vec<v1::BalanceRecord>, Vec<v1::RowRefusal>) {
    let requested = rows.iter().filter(|row| {
        assets.is_empty()
            || row
                .get("ccy")
                .and_then(Value::as_str)
                .is_some_and(|asset| assets.iter().any(|wanted| wanted == asset))
    });
    decode_rows(requested, |value| -> Result<_, OkxResponseError> {
        let record = decode(object(value)?)?;
        record.validate_contract()?;
        Ok(Some(record))
    })
}

fn unified_balance(row: &Map<String, Value>) -> Result<v1::BalanceRecord, OkxResponseError> {
    let asset = text(row, "ccy")?.to_owned();
    let balance = v1::BalanceRecord {
        asset,
        balance: Some(v1::balance_record::Balance::Unified(v1::UnifiedBalance {
            wallet_balance: Some(decimal(row, "cashBal")?),
            equity: Some(decimal(row, "eq")?),
            available_balance: Some(decimal(row, "availBal")?),
            borrowed: optional_decimal(row, "liab")?,
            unrealized_profit: optional_decimal(row, "upl")?,

            interest: None,
            locked: None,
            net_asset: None,
            spot_borrow: None,
        })),

        freshness: None,
    };
    balance.validate_contract()?;
    Ok(balance)
}

fn funding_balance(row: &Map<String, Value>) -> Result<v1::BalanceRecord, OkxResponseError> {
    let available = decimal(row, "availBal")?;
    let frozen = decimal(row, "frozenBal")?;
    let total = decimal(row, "bal")?;
    if compare_venue_decimals(&add_venue_decimals(&available, &frozen)?, &total)?
        != std::cmp::Ordering::Equal
    {
        return Err(OkxResponseError::Unsupported {
            field: "bal",
            value: "does not equal availBal + frozenBal".to_owned(),
        });
    }
    let balance = v1::BalanceRecord {
        asset: text(row, "ccy")?.to_owned(),
        balance: Some(v1::balance_record::Balance::Funding(v1::FundingBalance {
            available_balance: Some(available),
            frozen_balance: Some(frozen),
        })),

        freshness: None,
    };
    balance.validate_contract()?;
    Ok(balance)
}

// OKX documents the order-row `fee` as accumulated fee *and* rebate, so a positive
// token is legal on rebate accounts and carries the same signed meaning as a fill fee.
// The contract keeps commission and rebate on the execution facts, so this reads and
// validates the row's own values without copying them onto the order fact.
fn validate_order_fee_fields(row: &Map<String, Value>) -> Result<(), OkxResponseError> {
    let charge = optional_signed_charge(row, "fee", "feeCcy")?;
    let (rebate, rebate_asset) = optional_positive_fact(row, "rebate", "rebateCcy")?;
    let (commission, commission_asset, fee_rebate, _fee_rebate_asset) = match charge {
        Some(facts) => (
            Some(facts.commission),
            Some(facts.commission_asset),
            facts.rebate,
            facts.rebate_asset,
        ),
        None => (None, None, None, None),
    };
    if fee_rebate.is_some() && rebate.is_some() {
        return Err(OkxResponseError::Unsupported {
            field: "rebate",
            value: "positive fee alongside an explicit rebate".to_owned(),
        });
    }
    let _ = (commission, commission_asset, rebate, rebate_asset);
    Ok(())
}

fn optional_signed_charge(
    row: &Map<String, Value>,
    value_field: &'static str,
    asset_field: &'static str,
) -> Result<Option<OkxFeeFacts>, OkxResponseError> {
    let Some(token) = nonempty(row, value_field)? else {
        if nonempty(row, asset_field)?.is_some() {
            return Err(OkxResponseError::Unsupported {
                field: asset_field,
                value: "asset without amount".to_owned(),
            });
        }
        return Ok(None);
    };
    let Some(asset) = nonempty(row, asset_field)? else {
        if decimal_is_zero(&decimal_token(token)?) {
            return Ok(None);
        }
        return Err(OkxResponseError::Missing(asset_field));
    };
    split_signed_fee(token, asset.to_owned()).map(Some)
}

fn optional_positive_fact(
    row: &Map<String, Value>,
    value_field: &'static str,
    asset_field: &'static str,
) -> Result<(Option<v1::ExactDecimal>, Option<String>), OkxResponseError> {
    let Some(token) = nonempty(row, value_field)? else {
        if nonempty(row, asset_field)?.is_some() {
            return Err(OkxResponseError::Unsupported {
                field: asset_field,
                value: "asset without amount".to_owned(),
            });
        }
        return Ok((None, None));
    };
    let value = decimal_token(token)?;
    if decimal_is_zero(&value) && nonempty(row, asset_field)?.is_none() {
        return Ok((None, None));
    }
    if token.starts_with('-') || decimal_is_zero(&value) {
        return Err(OkxResponseError::Unsupported {
            field: value_field,
            value: token.to_owned(),
        });
    }
    let asset = nonempty(row, asset_field)?
        .ok_or(OkxResponseError::Missing(asset_field))?
        .to_owned();
    Ok((Some(value), Some(asset)))
}

pub(super) fn signed_fill_fee_fields(
    row: &Map<String, Value>,
    fee_field: &'static str,
    asset_field: &'static str,
) -> Result<OkxFeeFacts, OkxResponseError> {
    let token = nonempty(row, fee_field)?.ok_or(OkxResponseError::Missing(fee_field))?;
    let asset = nonempty(row, asset_field)?
        .ok_or(OkxResponseError::Missing(asset_field))?
        .to_owned();
    split_signed_fee(token, asset)
}

fn split_signed_fee(token: &str, asset: String) -> Result<OkxFeeFacts, OkxResponseError> {
    let value = decimal_token(token)?;
    if token.starts_with('-') && !decimal_is_zero(&value) {
        return Ok(OkxFeeFacts {
            commission: negate_venue_decimal(&value)?,
            commission_asset: asset,
            rebate: None,
            rebate_asset: None,
        });
    }
    if decimal_is_zero(&value) {
        return Ok(OkxFeeFacts {
            commission: value,
            commission_asset: asset,
            rebate: None,
            rebate_asset: None,
        });
    }
    Ok(OkxFeeFacts {
        commission: decimal_token("0")?,
        commission_asset: asset.clone(),
        rebate: Some(value),
        rebate_asset: Some(asset),
    })
}

fn fee_rate_bps(
    token: &str,
) -> Result<(v1::ExactDecimal, Option<v1::ExactDecimal>), OkxResponseError> {
    let value = decimal_token(token)?;
    if token.starts_with('-') && !decimal_is_zero(&value) {
        return Ok((
            multiply_decimal_power_of_ten(&negate_venue_decimal(&value)?, 4)?,
            None,
        ));
    }
    if decimal_is_zero(&value) {
        return Ok((value, None));
    }
    Ok((
        decimal_token("0")?,
        Some(multiply_decimal_power_of_ten(&value, 4)?),
    ))
}

fn order_reference(
    scope: &v1::ExecutionAccountScope,
    instrument: &v1::InstrumentIdentity,
    client_order_id: Option<&str>,
    exchange_order_id: Option<&str>,
) -> v1::OrderReference {
    v1::OrderReference {
        account_scope: Some(scope.clone()),
        instrument: Some(instrument.clone()),
        client_order_id: client_order_id.map(ToOwned::to_owned),
        exchange_order_id: exchange_order_id.map(ToOwned::to_owned),
    }
}

fn selector_client_id(selector: &v1::OrderSelector) -> Option<&str> {
    match selector.order_id.as_ref() {
        Some(v1::order_selector::OrderId::ClientOrderId(value)) => Some(value),
        _ => None,
    }
}

pub(super) fn order_type(value: &str) -> Result<v1::OrderType, OkxResponseError> {
    match value {
        "market" => Ok(v1::OrderType::Market),
        "optimal_limit_ioc" => Ok(v1::OrderType::OptimalLimitIoc),
        "limit" | "post_only" | "fok" | "ioc" => Ok(v1::OrderType::Limit),
        value => Err(OkxResponseError::Unsupported {
            field: "ordType",
            value: value.to_owned(),
        }),
    }
}

pub(super) fn order_constraint(
    value: &str,
) -> Result<v1::OrderExecutionConstraint, OkxResponseError> {
    match value {
        "limit" => Ok(v1::OrderExecutionConstraint::Gtc),
        "post_only" => Ok(v1::OrderExecutionConstraint::PostOnly),
        "fok" => Ok(v1::OrderExecutionConstraint::Fok),
        "ioc" => Ok(v1::OrderExecutionConstraint::Ioc),
        value => Err(OkxResponseError::Unsupported {
            field: "ordType",
            value: value.to_owned(),
        }),
    }
}

/// Classifies one raw OKX order state.
///
/// `live` and `partially_filled` both mean the order can still execute, so they
/// are live in EXI's three-state model.
pub(super) fn order_state(value: &str) -> Result<VenueOrderState, OkxResponseError> {
    match value {
        "live" | "partially_filled" => Ok(VenueOrderState::Live),
        "filled" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Filled)),
        "canceled" | "mmp_canceled" => {
            Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Canceled))
        }
        "order_failed" => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Rejected)),
        value => Err(OkxResponseError::Unsupported {
            field: "state",
            value: value.to_owned(),
        }),
    }
}

fn account_level(value: &str) -> Result<u8, OkxResponseError> {
    match value {
        "1" => Ok(1),
        "2" => Ok(2),
        "3" => Ok(3),
        "4" => Ok(4),
        value => Err(OkxResponseError::Unsupported {
            field: "acctLv",
            value: value.to_owned(),
        }),
    }
}

pub(super) fn execution_liquidity(value: &str) -> Result<bool, OkxResponseError> {
    match value {
        "M" => Ok(true),
        "T" => Ok(false),
        value => Err(OkxResponseError::Unsupported {
            field: "execType",
            value: value.to_owned(),
        }),
    }
}

pub(super) fn side(value: &str) -> Result<v1::OrderSide, OkxResponseError> {
    match value {
        "buy" => Ok(v1::OrderSide::Buy),
        "sell" => Ok(v1::OrderSide::Sell),
        value => Err(OkxResponseError::Unsupported {
            field: "side",
            value: value.to_owned(),
        }),
    }
}

pub(super) fn position_side(value: &str) -> Result<v1::PositionSide, OkxResponseError> {
    match value {
        "net" => Ok(v1::PositionSide::OneWay),
        "long" => Ok(v1::PositionSide::Long),
        "short" => Ok(v1::PositionSide::Short),
        value => Err(OkxResponseError::Unsupported {
            field: "posSide",
            value: value.to_owned(),
        }),
    }
}

/// An order's side and its origin: a spot order's one-way side is the market's
/// structure; a swap order's is the venue's `posSide`, absent when unstated.
pub(super) fn order_position_side(
    market_type: i32,
    stated: Option<&str>,
) -> Result<Option<(v1::PositionSide, v1::ValueOrigin)>, OkxResponseError> {
    if market_type == v1::MarketType::Spot as i32 {
        return Ok(Some((v1::PositionSide::OneWay, v1::ValueOrigin::Derived)));
    }
    stated
        .map(|value| Ok((position_side(value)?, v1::ValueOrigin::Venue)))
        .transpose()
}

/// OKX states no cumulative quote quantity for an order, and its average price
/// may be rounded, so filled quantity × average price is not exact. The quote is
/// derived only for an order with nothing filled: zero.
pub(super) fn derived_cumulative_quote(
    executed_quantity: &v1::ExactDecimal,
) -> Option<v1::ExactDecimal> {
    decimal_is_zero(executed_quantity).then(|| executed_quantity.clone())
}

/// An order's stated size `sz`. OKX documents `tgtCcy` for Spot market orders
/// only, and sizes such an order in the unit it names, `base_ccy` or
/// `quote_ccy`. A Spot market order that names no unit takes the documented
/// default: quote currency for a buy and base currency for a sell. Every other
/// order is sized in base units on Spot and in contracts on swaps, and its
/// `tgtCcy` is not read.
pub(super) fn order_size(
    row: &Map<String, Value>,
    market_type: i32,
    order_type: v1::OrderType,
    mapping: &super::catalog::OkxInstrument,
    size: v1::ExactDecimal,
) -> Result<v1::OrderSize, OkxResponseError> {
    let spot_market =
        market_type == v1::MarketType::Spot as i32 && order_type == v1::OrderType::Market;
    let size = if spot_market {
        match nonempty(row, "tgtCcy")? {
            Some("quote_ccy") => v1::order_size::Size::QuoteQuantity(size),
            Some("base_ccy") => v1::order_size::Size::BaseQuantity(mapping.base_quantity(&size)?),
            None => match side(text(row, "side")?)? {
                v1::OrderSide::Buy => v1::order_size::Size::QuoteQuantity(size),
                v1::OrderSide::Sell => {
                    v1::order_size::Size::BaseQuantity(mapping.base_quantity(&size)?)
                }
                v1::OrderSide::Unspecified => unreachable!(),
            },
            Some(value) => {
                return Err(OkxResponseError::Unsupported {
                    field: "tgtCcy",
                    value: value.to_owned(),
                })
            }
        }
    } else {
        v1::order_size::Size::BaseQuantity(mapping.base_quantity(&size)?)
    };
    Ok(v1::OrderSize { size: Some(size) })
}

/// One swap position row as a record; the REST and stream paths share it so they agree.
pub(super) fn position_record(
    row: &Map<String, Value>,
    instrument: v1::InstrumentIdentity,
    position_side: v1::PositionSide,
    quantity: v1::ExactDecimal,
) -> Result<v1::PositionRecord, OkxResponseError> {
    let notional = optional_decimal(row, "notionalUsd")?;
    let position = v1::PositionRecord {
        instrument: Some(instrument),
        position_side: position_side as i32,
        quantity: Some(quantity),
        entry_price: optional_decimal(row, "avgPx")?,
        mark_price: optional_decimal(row, "markPx")?,
        notional_origin: notional.is_some().then_some(v1::ValueOrigin::Venue as i32),
        notional,
        unrealized_pnl: optional_decimal(row, "upl")?,
        liquidation_price: None,
        leverage_value: optional_decimal(row, "lever")?,
        leverage: nonempty(row, "lever")?
            .map(|value| {
                value.parse().map_err(|_| OkxResponseError::Unsupported {
                    field: "lever",
                    value: value.to_owned(),
                })
            })
            .transpose()?,
        margin_mode: Some(margin_mode(text(row, "mgnMode")?)? as i32),
        update_time: Some(timestamp(
            i64_text(row, "uTime")?,
            v1::TimestampKind::SourceTransaction,
        )),

        freshness: None,
    };
    position.validate_contract()?;
    Ok(position)
}

pub(super) fn margin_mode(value: &str) -> Result<v1::MarginMode, OkxResponseError> {
    match value {
        "cross" => Ok(v1::MarginMode::Cross),
        "isolated" => Ok(v1::MarginMode::Isolated),
        value => Err(OkxResponseError::Unsupported {
            field: "mgnMode",
            value: value.to_owned(),
        }),
    }
}

pub(super) fn timestamp(epoch_ms: i64, kind: v1::TimestampKind) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: epoch_ms,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: kind as i32,
    }
}

fn object(value: &Value) -> Result<&Map<String, Value>, OkxResponseError> {
    value.as_object().ok_or(OkxResponseError::Malformed)
}

fn array<'a>(
    row: &'a Map<String, Value>,
    field: &'static str,
) -> Result<&'a [Value], OkxResponseError> {
    row.get(field)
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .ok_or(OkxResponseError::Missing(field))
}

fn text<'a>(row: &'a Map<String, Value>, field: &'static str) -> Result<&'a str, OkxResponseError> {
    row.get(field)
        .and_then(Value::as_str)
        .ok_or(OkxResponseError::Missing(field))
}

fn nonempty<'a>(
    row: &'a Map<String, Value>,
    field: &'static str,
) -> Result<Option<&'a str>, OkxResponseError> {
    Ok(row
        .get(field)
        .and_then(Value::as_str)
        .filter(|value| !value.is_empty()))
}

fn decimal(
    row: &Map<String, Value>,
    field: &'static str,
) -> Result<v1::ExactDecimal, OkxResponseError> {
    decimal_token(text(row, field)?)
}

fn optional_decimal(
    row: &Map<String, Value>,
    field: &'static str,
) -> Result<Option<v1::ExactDecimal>, OkxResponseError> {
    nonempty(row, field)?.map(decimal_token).transpose()
}

pub(super) fn decimal_token(token: &str) -> Result<v1::ExactDecimal, OkxResponseError> {
    Ok(parse_venue_decimal(token.as_bytes())?)
}

pub(super) fn decimal_is_zero(value: &v1::ExactDecimal) -> bool {
    value.unscaled == [0] || value.unscaled.is_empty()
}

pub(super) fn response_source_timestamp(body: &[u8]) -> Result<v1::Timestamp, OkxResponseError> {
    let root: Value = serde_json::from_slice(body).map_err(|_| OkxResponseError::Malformed)?;
    let root = root.as_object().ok_or(OkxResponseError::Malformed)?;
    let value = root
        .get("inTime")
        .or_else(|| root.get("outTime"))
        .and_then(Value::as_str)
        .ok_or(OkxResponseError::Missing("inTime/outTime"))?;
    let micros: i64 = value.parse().map_err(|_| OkxResponseError::Unsupported {
        field: "inTime/outTime",
        value: value.to_owned(),
    })?;
    if micros < 0 {
        return Err(OkxResponseError::Unsupported {
            field: "inTime/outTime",
            value: value.to_owned(),
        });
    }
    Ok(v1::Timestamp {
        epoch_value: micros,
        unit: v1::TimeUnit::Microseconds as i32,
        kind: v1::TimestampKind::SourceTransaction as i32,
    })
}

fn timestamp_to_milliseconds(value: &v1::Timestamp) -> Result<i64, OkxResponseError> {
    value.validate_contract()?;
    match v1::TimeUnit::try_from(value.unit).map_err(|_| OkxResponseError::Unsupported {
        field: "timestamp.unit",
        value: value.unit.to_string(),
    })? {
        v1::TimeUnit::Nanoseconds if value.epoch_value % 1_000_000 == 0 => {
            Ok(value.epoch_value / 1_000_000)
        }
        v1::TimeUnit::Microseconds if value.epoch_value % 1_000 == 0 => {
            Ok(value.epoch_value / 1_000)
        }
        v1::TimeUnit::Milliseconds => Ok(value.epoch_value),
        v1::TimeUnit::Seconds => {
            value
                .epoch_value
                .checked_mul(1_000)
                .ok_or(OkxResponseError::Unsupported {
                    field: "timestamp",
                    value: value.epoch_value.to_string(),
                })
        }
        _ => Err(OkxResponseError::Unsupported {
            field: "timestamp",
            value: value.epoch_value.to_string(),
        }),
    }
}

fn transfer_wallets(
    from: &str,
    to: &str,
) -> Result<(v1::WalletKind, v1::WalletKind), OkxResponseError> {
    match (from, to) {
        ("6", "18") => Ok((v1::WalletKind::Funding, v1::WalletKind::Unified)),
        ("18", "6") => Ok((v1::WalletKind::Unified, v1::WalletKind::Funding)),
        _ => Err(OkxResponseError::Unsupported {
            field: "from/to",
            value: format!("{from}/{to}"),
        }),
    }
}

/// The mapped transfer state; a state with no mapping is no status.
fn transfer_status(value: &str) -> Option<v1::TransferStatus> {
    match value {
        "success" | "2" => Some(v1::TransferStatus::Completed),
        "pending" | "0" | "1" => Some(v1::TransferStatus::Pending),
        "failed" | "-1" => Some(v1::TransferStatus::Failed),
        _ => None,
    }
}

fn transfer_time_ms(row: &Map<String, Value>) -> Result<i64, OkxResponseError> {
    for field in ["updatedTime", "ts", "uTime", "cTime"] {
        if nonempty(row, field)?.is_some() {
            return i64_text(row, field);
        }
    }
    Err(OkxResponseError::Missing("ts/updatedTime/uTime/cTime"))
}

/// The mapped venue state; a state with no mapping leaves the status absent.
fn external_transfer_status(
    kind: v1::ExternalTransferKind,
    value: &str,
) -> Result<Option<v1::ExternalTransferStatus>, OkxResponseError> {
    let status = match (kind, value) {
        (v1::ExternalTransferKind::Deposit, "2") => Some(v1::ExternalTransferStatus::Completed),
        (v1::ExternalTransferKind::Deposit, "0" | "1" | "8" | "11") => {
            Some(v1::ExternalTransferStatus::Pending)
        }
        (v1::ExternalTransferKind::Deposit, "12") => Some(v1::ExternalTransferStatus::Failed),
        (v1::ExternalTransferKind::Withdrawal, "-2") => Some(v1::ExternalTransferStatus::Canceled),
        (v1::ExternalTransferKind::Withdrawal, "-1") => Some(v1::ExternalTransferStatus::Failed),
        (v1::ExternalTransferKind::Withdrawal, "2") => Some(v1::ExternalTransferStatus::Completed),
        (v1::ExternalTransferKind::Withdrawal, "-3" | "0" | "1" | "7" | "10") => {
            Some(v1::ExternalTransferStatus::Pending)
        }
        (v1::ExternalTransferKind::Deposit | v1::ExternalTransferKind::Withdrawal, _) => None,
        (v1::ExternalTransferKind::Unspecified, _) => {
            return Err(OkxResponseError::Unsupported {
                field: "external transfer kind",
                value: (kind as i32).to_string(),
            });
        }
    };
    Ok(status)
}

fn i64_text(row: &Map<String, Value>, field: &'static str) -> Result<i64, OkxResponseError> {
    text(row, field)?
        .parse()
        .map_err(|_| OkxResponseError::Unsupported {
            field,
            value: row[field].to_string(),
        })
}

/// A flag, absent when the row leaves it out or leaves it empty.
pub(super) fn optional_bool_text(
    row: &Map<String, Value>,
    field: &'static str,
) -> Result<Option<bool>, OkxResponseError> {
    match row.get(field) {
        None | Some(Value::Null) => Ok(None),
        Some(Value::Bool(value)) => Ok(Some(*value)),
        Some(Value::String(value)) if value.is_empty() => Ok(None),
        Some(Value::String(value)) if value == "true" => Ok(Some(true)),
        Some(Value::String(value)) if value == "false" => Ok(Some(false)),
        Some(value) => Err(OkxResponseError::Unsupported {
            field,
            value: value.to_string(),
        }),
    }
}
