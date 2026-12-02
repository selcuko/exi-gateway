use super::epoch_ms;
use super::protobuf::wire;
use crate::clock::{epoch_ms_now, ExiClockError};
use crate::venue::{
    is_zero_decimal, multiply_venue_decimals, parse_venue_decimal, OrderProvenance,
    VenueDecimalError, VenueOrderState,
};
use crate::{DecodedPrivateEvent, DecodedPrivateFrame, PrivateFrameOutcome};
use exi_contract::v1;
use exi_contract::{ContractValidationError, ValidateContract};
use prost::Message;
use std::collections::BTreeMap;
use thiserror::Error;
use wire::push_data_v3_api_wrapper::Body;

#[derive(Debug, Error)]
pub enum MexcSpotPrivateStreamDecodeError {
    #[error("invalid MEXC spot private-stream protobuf")]
    Protobuf(#[from] prost::DecodeError),
    #[error("MEXC spot private-stream frame omitted {0}")]
    Missing(&'static str),
    #[error("MEXC spot private-stream channel is unsupported: {0}")]
    UnsupportedTopic(String),
    #[error("MEXC spot private-stream field {field} contains unsupported value {value}")]
    Unsupported { field: &'static str, value: String },
    #[error("MEXC spot private deal has no durable order-type identity for order {0}")]
    MissingOrderIdentity(String),
    #[error("MEXC spot private order identity changed for exchange order {0}")]
    IdentityMismatch(String),
    #[error(transparent)]
    Decimal(#[from] VenueDecimalError),
    #[error(transparent)]
    Clock(#[from] ExiClockError),
    #[error(transparent)]
    Contract(#[from] ContractValidationError),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MexcSpotPrivateOrderIdentity {
    pub client_order_id: String,
    pub order_type: v1::OrderType,
    /// The side every fill of this order takes, when its type fixes it: a
    /// post-only order only makes, a market order only takes.
    pub fill_is_maker: Option<bool>,
}

/// Decodes MEXC's spot private pushes, which arrive as protobuf
/// `PushDataV3ApiWrapper` frames. Proto3 does not send an empty string, a zero
/// or `false` on a field without presence, so each of those reads as unset.
#[derive(Debug, Default)]
pub struct MexcSpotPrivateFrameDecoder {
    order_identities: BTreeMap<String, MexcSpotPrivateOrderIdentity>,
}

impl MexcSpotPrivateFrameDecoder {
    #[must_use]
    pub fn with_order_identities(
        order_identities: BTreeMap<String, MexcSpotPrivateOrderIdentity>,
    ) -> Self {
        Self { order_identities }
    }

    pub fn remember_order_identity(
        &mut self,
        exchange_order_id: String,
        identity: MexcSpotPrivateOrderIdentity,
    ) -> Result<(), MexcSpotPrivateStreamDecodeError> {
        if let Some(existing) = self.order_identities.get(&exchange_order_id) {
            if existing != &identity {
                return Err(MexcSpotPrivateStreamDecodeError::IdentityMismatch(
                    exchange_order_id,
                ));
            }
            return Ok(());
        }
        self.order_identities.insert(exchange_order_id, identity);
        Ok(())
    }

    pub fn decode(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        body: &[u8],
    ) -> Result<PrivateFrameOutcome, MexcSpotPrivateStreamDecodeError> {
        let wrapper = wire::PushDataV3ApiWrapper::decode(body)?;
        let send_time_ms = venue_time_ms(
            wrapper
                .send_time
                .ok_or(MexcSpotPrivateStreamDecodeError::Missing("sendTime"))?,
            "sendTime",
        )?;
        let symbol = wrapper.symbol.filter(|symbol| !symbol.is_empty());
        let event = match wrapper.body {
            Some(Body::PrivateOrders(order)) => {
                self.decode_order(scope, required_symbol(symbol)?, send_time_ms, order)?
            }
            Some(Body::PrivateDeals(deal)) => {
                self.decode_deal(required_symbol(symbol)?, send_time_ms, deal)?
            }
            Some(Body::PrivateAccount(account)) => decode_account(send_time_ms, account)?,
            _ => {
                return Err(MexcSpotPrivateStreamDecodeError::UnsupportedTopic(
                    wrapper.channel,
                ));
            }
        };
        Ok(PrivateFrameOutcome::Data(DecodedPrivateFrame::events(
            vec![event],
            false,
        )))
    }

    /// One MEXC spot order frame reports the order's own state and cumulative
    /// quantity, which is the order fact and nothing else.
    fn decode_order(
        &mut self,
        scope: &v1::ExecutionAccountScope,
        symbol: String,
        send_time_ms: i64,
        order: wire::PrivateOrdersV3Api,
    ) -> Result<DecodedPrivateEvent, MexcSpotPrivateStreamDecodeError> {
        let exchange_order_id = required_text(order.id, "privateOrders.id")?;
        let client_order_id = required_text(order.client_id, "privateOrders.clientId")?;
        let (order_type, fill_is_maker) = private_order_type(order.order_type)?;
        let identity = MexcSpotPrivateOrderIdentity {
            client_order_id: client_order_id.clone(),
            order_type,
            fill_is_maker,
        };
        self.remember_order_identity(exchange_order_id.clone(), identity)?;
        let venue_status = order.status.to_string();
        let state = private_order_state(order.status)?;
        let executed_quantity = optional_decimal(&order.cumulative_quantity)?;
        // The average price is rounded, so the quote total is only the venue's own.
        let (cumulative_quote_quantity, cumulative_quote_quantity_origin) =
            match optional_decimal(&order.cumulative_amount)? {
                Some(amount) => (Some(amount), Some(v1::ValueOrigin::Venue as i32)),
                None if executed_quantity.as_ref().is_some_and(is_zero_decimal) => (
                    Some(parse_venue_decimal(b"0")?),
                    Some(v1::ValueOrigin::Derived as i32),
                ),
                None => (None, None),
            };
        let mut record = v1::OrderRecord {
            order: Some(v1::OrderReference {
                account_scope: Some(scope.clone()),
                instrument: Some(spot_instrument(&symbol)),
                client_order_id: Some(client_order_id),
                exchange_order_id: Some(exchange_order_id.clone()),
            }),
            executed_quantity: executed_quantity.clone(),
            cumulative_quote_quantity,
            cumulative_quote_quantity_origin,
            position_side: Some(v1::PositionSide::OneWay as i32),
            position_side_origin: Some(v1::ValueOrigin::Derived as i32),
            source_time: Some(timestamp(
                send_time_ms,
                v1::TimestampKind::SourceTransaction,
            )?),
            ..Default::default()
        };
        let mut provenance = OrderProvenance::new(
            state,
            &venue_status,
            timestamp(epoch_ms_now()?, v1::TimestampKind::Producer)?,
        )
        .with_terminal_at(timestamp(send_time_ms, v1::TimestampKind::SourceEvent)?);
        if let Some(executed_quantity) = executed_quantity {
            provenance = provenance.with_venue_cumulative_filled_quantity(executed_quantity);
        }
        provenance.apply(&mut record)?;
        decoded_event(
            send_time_ms,
            format!("order:{exchange_order_id}:{venue_status}:{send_time_ms}"),
            v1::private_event_payload::Payload::Order(Box::new(record)),
        )
    }

    fn decode_deal(
        &mut self,
        symbol: String,
        send_time_ms: i64,
        deal: wire::PrivateDealsV3Api,
    ) -> Result<DecodedPrivateEvent, MexcSpotPrivateStreamDecodeError> {
        let exchange_order_id = required_text(deal.order_id, "privateDeals.orderId")?;
        let identity = self
            .order_identities
            .get(&exchange_order_id)
            .cloned()
            .ok_or_else(|| {
                MexcSpotPrivateStreamDecodeError::MissingOrderIdentity(exchange_order_id.clone())
            })?;
        if stated(deal.client_order_id).is_some_and(|value| value != identity.client_order_id) {
            return Err(MexcSpotPrivateStreamDecodeError::IdentityMismatch(
                exchange_order_id,
            ));
        }
        let trade_id = required_text(deal.trade_id, "privateDeals.tradeId")?;
        let transact_time_ms = venue_time_ms(deal.time, "privateDeals.time")?;
        let price = required_decimal(&deal.price, "privateDeals.price")?;
        let quantity = required_decimal(&deal.quantity, "privateDeals.quantity")?;
        let (quote_quantity, quote_quantity_origin) = match optional_decimal(&deal.amount)? {
            Some(amount) => (amount, v1::ValueOrigin::Venue),
            None => (
                multiply_venue_decimals(&price, &quantity)?,
                v1::ValueOrigin::Derived,
            ),
        };
        // Proto3 does not send `false`, so the flag states only a maker fill.
        let (is_maker, is_maker_origin) = if deal.is_maker {
            (Some(true), Some(v1::ValueOrigin::Venue as i32))
        } else {
            (
                identity.fill_is_maker,
                identity
                    .fill_is_maker
                    .map(|_| v1::ValueOrigin::Derived as i32),
            )
        };
        let fill = v1::FillRecord {
            is_maker_origin,
            quote_quantity_origin: quote_quantity_origin as i32,
            instrument: Some(spot_instrument(&symbol)),
            client_order_id: identity.client_order_id,
            exchange_order_id,
            trade_id: trade_id.clone(),
            side: private_side(deal.trade_type)? as i32,
            price: Some(price),
            quantity: Some(quantity),
            quote_quantity: Some(quote_quantity),
            commission: Some(required_decimal(
                &deal.fee_amount,
                "privateDeals.feeAmount",
            )?),
            commission_asset: required_text(deal.fee_currency, "privateDeals.feeCurrency")?,
            is_maker,
            transact_time: Some(timestamp(
                transact_time_ms,
                v1::TimestampKind::SourceTransaction,
            )?),
            rebate: None,
            rebate_asset: None,
            realized_pnl: None,
            realized_pnl_asset: None,

            namespace: None,
            native_execution_type: None,
            forced_cause: None,
            position_side: None,
        };
        fill.validate_contract()?;
        decoded_event(
            send_time_ms,
            format!("fill:{trade_id}"),
            v1::private_event_payload::Payload::Fill(Box::new(fill)),
        )
    }
}

fn decode_account(
    send_time_ms: i64,
    account: wire::PrivateAccountV3Api,
) -> Result<DecodedPrivateEvent, MexcSpotPrivateStreamDecodeError> {
    let asset = required_text(account.vcoin_name, "privateAccount.vcoinName")?;
    let clear_time_ms = match account.time {
        0 => send_time_ms,
        time => venue_time_ms(time, "privateAccount.time")?,
    };
    decoded_event(
        send_time_ms,
        format!("account:{asset}:{clear_time_ms}"),
        v1::private_event_payload::Payload::BalanceUpdate(v1::PrivateBalanceUpdate {
            wallet: v1::WalletKind::Spot as i32,
            asset,
            patch: Some(v1::PrivateBalancePatch {
                free: optional_decimal(&account.balance_amount)?,
                locked: optional_decimal(&account.frozen_amount)?,
                // The account push states the account change's own time, which
                // is the transaction time the account picture carries forward.
                source_time: Some(timestamp(
                    send_time_ms,
                    v1::TimestampKind::SourceTransaction,
                )?),
                ..Default::default()
            }),
        }),
    )
}

fn decoded_event(
    source_event_time_ms: i64,
    venue_event_id: String,
    payload: v1::private_event_payload::Payload,
) -> Result<DecodedPrivateEvent, MexcSpotPrivateStreamDecodeError> {
    let payload = v1::PrivateEventPayload {
        payload: Some(payload),
    };
    payload.validate_contract()?;
    Ok(DecodedPrivateEvent {
        market_type: v1::MarketType::Spot,
        source_timestamp: timestamp(source_event_time_ms, v1::TimestampKind::SourceEvent)?,
        source_sequence: None,
        venue_event_id,
        payload,
    })
}

fn private_side(value: i32) -> Result<v1::OrderSide, MexcSpotPrivateStreamDecodeError> {
    match value {
        1 => Ok(v1::OrderSide::Buy),
        2 => Ok(v1::OrderSide::Sell),
        value => Err(MexcSpotPrivateStreamDecodeError::Unsupported {
            field: "tradeType",
            value: value.to_string(),
        }),
    }
}

/// One MEXC spot order type code: 1 limit, 2 post-only, 3 IOC, 4 FOK, 5 market.
fn private_order_type(
    value: i32,
) -> Result<(v1::OrderType, Option<bool>), MexcSpotPrivateStreamDecodeError> {
    match value {
        1 | 3 | 4 => Ok((v1::OrderType::Limit, None)),
        2 => Ok((v1::OrderType::Limit, Some(true))),
        5 => Ok((v1::OrderType::Market, Some(false))),
        value => Err(MexcSpotPrivateStreamDecodeError::Unsupported {
            field: "orderType",
            value: value.to_string(),
        }),
    }
}

/// Classifies one MEXC spot private order status code.
///
/// Codes 1 and 3 mean the order can still execute, so they are live in EXI's
/// three-state model.
fn private_order_state(value: i32) -> Result<VenueOrderState, MexcSpotPrivateStreamDecodeError> {
    match value {
        1 | 3 => Ok(VenueOrderState::Live),
        2 => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Filled)),
        4 | 5 => Ok(VenueOrderState::Terminal(v1::TerminalOrderReason::Canceled)),
        value => Err(MexcSpotPrivateStreamDecodeError::Unsupported {
            field: "status",
            value: value.to_string(),
        }),
    }
}

fn spot_instrument(symbol: &str) -> v1::InstrumentIdentity {
    v1::InstrumentIdentity {
        instrument_id: format!("instrument://mexc/spot/{symbol}"),
        venue: v1::ExiVenue::Mexc as i32,
        market_type: v1::MarketType::Spot as i32,
        venue_symbol: symbol.to_owned(),
    }
}

fn required_symbol(symbol: Option<String>) -> Result<String, MexcSpotPrivateStreamDecodeError> {
    symbol.ok_or(MexcSpotPrivateStreamDecodeError::Missing("symbol"))
}

fn stated(value: String) -> Option<String> {
    (!value.is_empty()).then_some(value)
}

fn required_text(
    value: String,
    field: &'static str,
) -> Result<String, MexcSpotPrivateStreamDecodeError> {
    stated(value).ok_or(MexcSpotPrivateStreamDecodeError::Missing(field))
}

fn optional_decimal(
    value: &str,
) -> Result<Option<v1::ExactDecimal>, MexcSpotPrivateStreamDecodeError> {
    if value.is_empty() {
        return Ok(None);
    }
    Ok(Some(parse_venue_decimal(value.as_bytes())?))
}

fn required_decimal(
    value: &str,
    field: &'static str,
) -> Result<v1::ExactDecimal, MexcSpotPrivateStreamDecodeError> {
    optional_decimal(value)?.ok_or(MexcSpotPrivateStreamDecodeError::Missing(field))
}

/// A MEXC spot private time, which the docs state in milliseconds.
fn venue_time_ms(value: i64, field: &'static str) -> Result<i64, MexcSpotPrivateStreamDecodeError> {
    epoch_ms(value).ok_or_else(|| MexcSpotPrivateStreamDecodeError::Unsupported {
        field,
        value: value.to_string(),
    })
}

fn timestamp(
    epoch_ms: i64,
    kind: v1::TimestampKind,
) -> Result<v1::Timestamp, MexcSpotPrivateStreamDecodeError> {
    if epoch_ms < 0 {
        return Err(MexcSpotPrivateStreamDecodeError::Unsupported {
            field: "timestamp",
            value: epoch_ms.to_string(),
        });
    }
    let timestamp = v1::Timestamp {
        epoch_value: epoch_ms,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: kind as i32,
    };
    timestamp.validate_contract()?;
    Ok(timestamp)
}
