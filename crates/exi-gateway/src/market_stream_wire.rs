//! Wire encoding of one subscriber stream item.
//!
//! A delivered event keeps its feed key shared with the hub's sequence state,
//! so its contract message carries no key while it lives. This encoder writes
//! the contract's `MarketStreamItem` bytes and takes the key's field straight
//! from the shared key instead of building an owned key, so delivering and
//! encoding an event copies no key string and no encoded key. The bytes are
//! exactly the generated encoder's, field for field and length for length; the
//! module's test compares them.

use crate::{MarketStreamDelivery, SequencedMarketEvent};
use exi_contract::v1;
use prost::bytes::BufMut;
use prost::encoding;
use prost::Message;

/// The `MarketStreamItem.event` oneof field's tag: field one, length-delimited.
const EVENT_TAG: u8 = 0x0a;

/// Append one delivery's `MarketStreamItem` bytes to `buffer`.
pub(crate) fn encode_item(delivery: &MarketStreamDelivery, buffer: &mut impl BufMut) {
    match delivery {
        MarketStreamDelivery::Event(event) => {
            buffer.put_u8(EVENT_TAG);
            encoding::encode_varint(event.encoded_len() as u64, buffer);
            encode_event(event, buffer);
        }
        MarketStreamDelivery::Status(item) => item.encode_raw(buffer),
    }
}

/// The wire length of one delivery's `MarketStreamItem`.
pub(crate) fn item_encoded_len(delivery: &MarketStreamDelivery) -> usize {
    match delivery {
        MarketStreamDelivery::Event(event) => {
            let len = event.encoded_len();
            1 + encoding::encoded_len_varint(len as u64) + len
        }
        MarketStreamDelivery::Status(item) => item.encoded_len(),
    }
}

/// Write the event message: every contract field in schema order, with the feed
/// key written from the shared key.
fn encode_event(event: &SequencedMarketEvent, buffer: &mut impl BufMut) {
    let message = event.message();
    if let Some(identity) = &message.identity {
        encoding::message::encode(1, identity, buffer);
    }
    encoding::message::encode(2, event.feed_key(), buffer);
    if let Some(conflation) = &message.conflation {
        encoding::message::encode(3, conflation, buffer);
    }
    if message.source_kind != 0 {
        encoding::int32::encode(4, &message.source_kind, buffer);
    }
    if let Some(channel) = message.source_channel {
        encoding::int32::encode(5, &channel, buffer);
    }
    if message.connection_epoch != 0 {
        encoding::uint64::encode(6, &message.connection_epoch, buffer);
    }
    if let Some(sequence) = message.source_sequence_first {
        encoding::uint64::encode(7, &sequence, buffer);
    }
    if let Some(sequence) = message.source_sequence_last {
        encoding::uint64::encode(8, &sequence, buffer);
    }
    if let Some(sequence) = message.source_sequence_previous {
        encoding::uint64::encode(9, &sequence, buffer);
    }
    encoding::message::encode_repeated(10, &message.source_timestamps, buffer);
    if let Some(received) = &message.receive_timestamp {
        encoding::message::encode(11, received, buffer);
    }
    if let Some(payload) = &message.payload {
        encoding::message::encode(12, payload, buffer);
    }
}

/// The gRPC codec for a subscriber stream: it encodes the shared delivery type
/// with the stream encoder and decodes the existing request message.
#[derive(Clone, Copy, Default)]
pub(crate) struct MarketStreamCodec;

impl tonic::codec::Codec for MarketStreamCodec {
    type Encode = crate::MarketStreamDelivery;
    type Decode = v1::MarketStreamRequest;
    type Encoder = MarketStreamEncoder;
    type Decoder = MarketStreamRequestDecoder;

    fn encoder(&mut self) -> Self::Encoder {
        MarketStreamEncoder
    }

    fn decoder(&mut self) -> Self::Decoder {
        MarketStreamRequestDecoder
    }
}

/// Decodes the existing request message with prost; the served request type
/// does not change.
#[derive(Clone, Copy, Default)]
pub(crate) struct MarketStreamRequestDecoder;

impl tonic::codec::Decoder for MarketStreamRequestDecoder {
    type Item = v1::MarketStreamRequest;
    type Error = tonic::Status;

    fn decode(
        &mut self,
        buffer: &mut tonic::codec::DecodeBuf<'_>,
    ) -> Result<Option<Self::Item>, Self::Error> {
        v1::MarketStreamRequest::decode(buffer)
            .map(Some)
            .map_err(|error| tonic::Status::internal(error.to_string()))
    }
}

/// Encodes a delivery with [`encode_item`], so an event's key comes from the
/// shared key and no owned key is built.
#[derive(Clone, Copy, Default)]
pub(crate) struct MarketStreamEncoder;

impl tonic::codec::Encoder for MarketStreamEncoder {
    type Item = crate::MarketStreamDelivery;
    type Error = tonic::Status;

    fn encode(
        &mut self,
        item: Self::Item,
        buffer: &mut tonic::codec::EncodeBuf<'_>,
    ) -> Result<(), Self::Error> {
        encode_item(&item, buffer);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SequencedMarketEvent;

    fn timestamp(value: i64, kind: v1::TimestampKind) -> v1::Timestamp {
        v1::Timestamp {
            epoch_value: value,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: kind as i32,
        }
    }

    fn decimal(value: u8) -> v1::ExactDecimal {
        v1::ExactDecimal {
            unscaled: vec![value],
            scale: 0,
        }
    }

    /// A sequenced event carrying every contract field the encoder writes.
    fn event() -> SequencedMarketEvent {
        let contract = v1::NormalizedMarketEvent {
            identity: Some(v1::EventIdentity {
                producer: Some(v1::ProducerIdentity {
                    instance_id: "exi-market-stream-wire-test".to_owned(),
                }),
                feed_sequence: 7,
            }),
            feed_key: Some(v1::FeedKey {
                instrument: Some(v1::InstrumentIdentity {
                    instrument_id: "instrument://binance/spot/BTCUSDT".to_owned(),
                    venue_symbol: "BTCUSDT".to_owned(),
                    venue: v1::ExiVenue::Binance as i32,
                    market_type: v1::MarketType::Spot as i32,
                }),
                family: v1::EventFamily::Bbo as i32,
                parameters: Some(v1::FeedParameters::default()),
            }),
            conflation: Some(v1::FeedConflation {
                superseded_feed_sequences: Some(v1::FeedSequenceRange { first: 5, last: 6 }),
            }),
            source_kind: v1::SourceKind::Websocket as i32,
            source_channel: Some(v1::SourceChannel::BookTicker as i32),
            connection_epoch: 3,
            source_sequence_first: Some(11),
            source_sequence_last: Some(12),
            source_sequence_previous: Some(10),
            source_timestamps: vec![
                timestamp(1, v1::TimestampKind::SourceEvent),
                timestamp(2, v1::TimestampKind::SourceTransaction),
            ],
            receive_timestamp: Some(timestamp(4, v1::TimestampKind::Receive)),
            payload: Some(v1::NormalizedEventPayload {
                payload: Some(v1::normalized_event_payload::Payload::Bbo(v1::BboPayload {
                    bid_price: Some(decimal(1)),
                    bid_quantity: Some(decimal(2)),
                    ask_price: Some(decimal(3)),
                    ask_quantity: Some(decimal(4)),
                })),
            }),
        };
        SequencedMarketEvent::relayed(contract).expect("the contract validates")
    }

    fn owned_item(event: &SequencedMarketEvent) -> v1::MarketStreamItem {
        v1::MarketStreamItem {
            item: Some(v1::market_stream_item::Item::Event(Box::new(
                event.clone().into_contract(),
            ))),
        }
    }

    /// The stream encoder writes the bytes the generated encoder writes.
    #[test]
    fn an_event_encodes_to_the_contract_bytes() {
        let event = event();
        let delivery = MarketStreamDelivery::Event(event.clone());
        let expected = owned_item(&event).encode_to_vec();
        let mut encoded = Vec::new();
        encode_item(&delivery, &mut encoded);
        assert_eq!(encoded, expected);
        assert_eq!(item_encoded_len(&delivery), expected.len());
        // A message longer than 127 bytes makes the length prefix multi-byte.
        assert!(expected.len() > 127);
    }

    /// A status item is its own generated encoding.
    #[test]
    fn a_status_encodes_to_its_contract_bytes() {
        let item = v1::MarketStreamItem {
            item: Some(v1::market_stream_item::Item::Admission(
                v1::FeedAdmissionResult::default(),
            )),
        };
        let delivery = MarketStreamDelivery::Status(Box::new(item.clone()));
        let expected = item.encode_to_vec();
        let mut encoded = Vec::new();
        encode_item(&delivery, &mut encoded);
        assert_eq!(encoded, expected);
        assert_eq!(item_encoded_len(&delivery), expected.len());
    }
}
