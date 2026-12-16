//! Venue observations shared by process handover and socket renewal.

use exi_contract::v1::{self, normalized_event_payload::Payload};
use prost::Message;
use std::collections::HashMap;

/// The comparison key's cheap form: a trade's id, a final candle's open time,
/// or a shared venue sequence. `None` means the whole content must be encoded.
#[must_use]
pub fn venue_key_prefix(event: &v1::NormalizedMarketEvent, shares: bool) -> Option<Vec<u8>> {
    match event
        .payload
        .as_ref()
        .and_then(|payload| payload.payload.as_ref())
    {
        // A trade's id first: one venue sequence can carry several trades.
        Some(Payload::Trade(trade)) if trade.trade_id.is_some() => {
            let id = trade.trade_id.as_deref().unwrap_or_default();
            let mut key = Vec::with_capacity(1 + id.len());
            key.push(b't');
            key.extend(id.as_bytes());
            Some(key)
        }
        Some(Payload::Kline(kline)) if kline.is_final == Some(true) => {
            // Encode into the key's own buffer: a separate encoded timestamp
            // would be a second allocation for the same bytes.
            let mut key =
                Vec::with_capacity(1 + kline.open_time.as_ref().map_or(0, Message::encoded_len));
            key.push(b'k');
            if let Some(open_time) = &kline.open_time {
                open_time
                    .encode(&mut key)
                    .expect("encoding into a Vec cannot fail");
            }
            Some(key)
        }
        _ if event.source_sequence_first.is_some()
            && event.source_sequence_last.is_some()
            && shares =>
        {
            let mut key = Vec::with_capacity(17);
            key.push(b's');
            key.extend(
                event
                    .source_sequence_first
                    .unwrap_or_default()
                    .to_be_bytes(),
            );
            key.extend(event.source_sequence_last.unwrap_or_default().to_be_bytes());
            Some(key)
        }
        _ => None,
    }
}

/// The next sequence must fall inside the incoming inclusive range.
#[must_use]
pub fn sequence_range_bridges(previous: u64, first: u64, last: u64) -> bool {
    previous
        .checked_add(1)
        .is_some_and(|expected| first <= expected && expected <= last)
}

#[derive(Default)]
pub(crate) struct Boundary {
    pub(crate) acknowledged: bool,
    pub(crate) seed: Option<u64>,
    pub(crate) incumbent: Vec<v1::NormalizedMarketEvent>,
    pub(crate) candidate: Vec<v1::NormalizedMarketEvent>,
}

impl Boundary {
    // Only the incumbent may have a prefix from before the overlap. Every
    // candidate observation must match in order, including repeated trades.
    pub(crate) fn matches(&self) -> bool {
        let Some(start) = self.candidate.first().and_then(|e| e.source_sequence_last) else {
            return false;
        };
        let prefix = self
            .incumbent
            .iter()
            .take_while(|event| event.source_sequence_last.is_some_and(|seq| seq < start))
            .count();
        let old = &self.incumbent[prefix..];
        if old.len() != self.candidate.len() {
            return false;
        }
        let mut previous = None;
        let mut seen = HashMap::new();
        for (l, r) in old.iter().zip(&self.candidate) {
            if l.source_sequence_first != r.source_sequence_first
                || l.source_sequence_last != r.source_sequence_last
                || l.payload != r.payload
                || l.source_timestamps != r.source_timestamps
            {
                return false;
            }
            let Some((first, last)) = r.source_sequence_first.zip(r.source_sequence_last) else {
                return false;
            };
            match r.payload.as_ref().and_then(|p| p.payload.as_ref()) {
                Some(Payload::Trade(t)) => {
                    let Some(id) = venue_key_prefix(r, false).filter(|key| key.len() > 1) else {
                        return false;
                    };
                    if seen.insert(id, t).is_some_and(|prior| prior != t)
                        || previous.is_some_and(|p| last < p)
                    {
                        return false;
                    }
                }
                Some(Payload::DepthDelta(_)) => {
                    let Some(anchor) = previous.or(self.seed) else {
                        return false;
                    };
                    if previous.is_none() && last <= anchor {
                        continue;
                    }
                    if !sequence_range_bridges(anchor, first, last) {
                        return false;
                    }
                }
                _ => return false,
            }
            previous = Some(last);
        }
        previous.is_some()
    }
}
