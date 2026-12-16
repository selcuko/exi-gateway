//! Venue observations shared by process handover and socket renewal.

use exi_contract::v1::{self, normalized_event_payload::Payload};
use prost::Message;
use std::collections::{HashMap, VecDeque};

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

/// Charge the input size of each retained observation. The two sockets and
/// all topics share one budget. Cumulative traffic is reported separately.
#[derive(Default)]
pub(crate) struct Buffer {
    bytes: usize,
    count: usize,
    pub(crate) peak_bytes: usize,
    pub(crate) peak_count: usize,
}

impl Buffer {
    pub(crate) const MAX_BYTES: usize = 4 * 1024 * 1024;
    const MAX_COUNT: usize = 8192;

    fn reserve(&mut self, bytes: usize) -> Result<(), &'static str> {
        if self.count == Self::MAX_COUNT || bytes > Self::MAX_BYTES - self.bytes {
            return Err("comparison overflow");
        }
        self.bytes += bytes;
        self.count += 1;
        self.peak_bytes = self.peak_bytes.max(self.bytes);
        self.peak_count = self.peak_count.max(self.count);
        Ok(())
    }

    fn release(&mut self, bytes: usize) {
        self.bytes -= bytes;
        self.count -= 1;
    }
}

struct Pending {
    event: v1::NormalizedMarketEvent,
    bytes: usize,
}

#[derive(Default)]
pub(crate) struct Boundary {
    pub(crate) acknowledged: bool,
    incumbent: VecDeque<Pending>,
    candidate: VecDeque<Pending>,
    trades: HashMap<Vec<u8>, (v1::TradePayload, usize)>,
    seed: Option<u64>,
    seed_requested: bool,
    aligned: bool,
    pub(crate) prefix_deltas: usize,
    previous: Option<u64>,
    failure: Option<&'static str>,
}

impl Boundary {
    pub(crate) fn unproved(&self) -> Option<&'static str> {
        if self.failure.is_some() {
            return self.failure;
        }
        if !self.acknowledged {
            return Some("awaiting acknowledgement");
        }
        if self.seed_requested && self.seed.is_none() {
            return Some("awaiting seed");
        }
        if !self.incumbent.is_empty() {
            return Some("incumbent ahead");
        }
        if !self.candidate.is_empty() {
            return Some("candidate ahead");
        }
        (!self.aligned || self.previous.is_none())
            .then_some("no shared observation past the anchor")
    }

    pub(crate) fn matches(&self) -> bool {
        self.unproved().is_none()
    }

    pub(crate) fn request_seed(&mut self) -> bool {
        self.failure.is_none() && !std::mem::replace(&mut self.seed_requested, true)
    }

    pub(crate) fn seeded(&mut self, sequence: Option<u64>, buffer: &mut Buffer) {
        self.seed = sequence;
        if sequence.is_none() {
            self.fail(buffer, "seed unavailable");
        } else {
            self.advance(buffer);
        }
    }

    fn fail(&mut self, buffer: &mut Buffer, reason: &'static str) {
        self.failure.get_or_insert(reason);
        self.discard(buffer);
    }

    pub(crate) fn discard(&mut self, buffer: &mut Buffer) {
        for pending in self.incumbent.drain(..).chain(self.candidate.drain(..)) {
            buffer.release(pending.bytes);
        }
        for (_, (_, bytes)) in self.trades.drain() {
            buffer.release(bytes);
        }
    }

    pub(crate) fn observe(
        &mut self,
        event: v1::NormalizedMarketEvent,
        candidate: bool,
        bytes: usize,
        buffer: &mut Buffer,
    ) -> Result<(), &'static str> {
        if self.failure.is_some() {
            return Ok(());
        }
        buffer.reserve(bytes)?;
        if candidate {
            self.candidate.push_back(Pending { event, bytes });
        } else {
            self.incumbent.push_back(Pending { event, bytes });
        }
        self.advance(buffer);
        Ok(())
    }

    // Only the incumbent can precede the first candidate observation. Once
    // aligned, compare one for one. A mismatch rules out the entire overlap.
    fn advance(&mut self, buffer: &mut Buffer) {
        while let (Some(old), Some(new)) = (self.incumbent.front(), self.candidate.front()) {
            let l = &old.event;
            let r = &new.event;
            let Some((first, last)) = r.source_sequence_first.zip(r.source_sequence_last) else {
                return self.fail(buffer, "missing sequence");
            };
            if self.seed_requested && self.seed.is_none() {
                return;
            }
            if !self.aligned && l.source_sequence_last.is_some_and(|seq| seq < last) {
                // The snapshot can lag the first candidate delta. Only the
                // incumbent covers the preceding range. It must account for
                // every sequence from the seed through the shared boundary.
                if let Some(seed) = self.seed {
                    let Some((start, end)) = l.source_sequence_first.zip(l.source_sequence_last)
                    else {
                        return self.fail(buffer, "missing sequence");
                    };
                    if !matches!(
                        l.payload.as_ref().and_then(|p| p.payload.as_ref()),
                        Some(Payload::DepthDelta(_))
                    ) {
                        return self.fail(buffer, "unexpected depth prefix");
                    }
                    match advance_depth(&mut self.previous, seed, start, end) {
                        Err(reason) => return self.fail(buffer, reason),
                        Ok(applied) => self.prefix_deltas += usize::from(applied),
                    }
                }
                buffer.release(self.incumbent.pop_front().unwrap().bytes);
                continue;
            }
            if l.source_sequence_first != r.source_sequence_first
                || l.source_sequence_last != r.source_sequence_last
            {
                return self.fail(buffer, "different sequence ranges");
            }
            if l.payload != r.payload {
                return self.fail(buffer, "different payloads");
            }
            if l.source_timestamps != r.source_timestamps {
                return self.fail(buffer, "different source times");
            }
            self.aligned = true;
            let mut retain_trade = false;
            match r.payload.as_ref().and_then(|p| p.payload.as_ref()) {
                Some(Payload::Trade(t)) => {
                    let Some(id) = venue_key_prefix(r, false).filter(|key| key.len() > 1) else {
                        return self.fail(buffer, "missing trade ID");
                    };
                    if self.previous.is_some_and(|p| last < p) {
                        return self.fail(buffer, "trade sequence regressed");
                    }
                    if let Some((prior, _)) = self.trades.get(&id) {
                        if prior != t {
                            return self.fail(buffer, "trade ID changed economics");
                        }
                    } else {
                        // Keep the charge for one copy until the trial ends.
                        self.trades.insert(id, (t.clone(), new.bytes));
                        retain_trade = true;
                    }
                    self.previous = Some(last);
                }
                Some(Payload::DepthDelta(_)) => {
                    let Some(seed) = self.seed else { return };
                    if let Err(reason) = advance_depth(&mut self.previous, seed, first, last) {
                        return self.fail(buffer, reason);
                    }
                }
                _ => return self.fail(buffer, "unsupported family"),
            }
            buffer.release(self.incumbent.pop_front().unwrap().bytes);
            let matched = self.candidate.pop_front().unwrap();
            if !retain_trade {
                buffer.release(matched.bytes);
            }
        }
    }
}

// A snapshot may already include the first deltas. After the first
// extension every further range must cover the next sequence.
fn advance_depth(
    previous: &mut Option<u64>,
    seed: u64,
    first: u64,
    last: u64,
) -> Result<bool, &'static str> {
    if previous.is_none() && last <= seed {
        return Ok(false);
    }
    if !sequence_range_bridges(previous.unwrap_or(seed), first, last) {
        return Err("depth gap");
    }
    *previous = Some(last);
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn delta(sequence: u64) -> v1::NormalizedMarketEvent {
        v1::NormalizedMarketEvent {
            source_sequence_first: Some(sequence),
            source_sequence_last: Some(sequence),
            payload: Some(v1::NormalizedEventPayload {
                payload: Some(Payload::DepthDelta(Default::default())),
            }),
            ..Default::default()
        }
    }

    #[test]
    fn matched_depth_releases_space_but_keeps_the_sequence_check() {
        let mut buffer = Buffer::default();
        let mut book = Boundary {
            acknowledged: true,
            ..Default::default()
        };
        assert!(book.request_seed());
        // Both streams can get ahead of the REST reply. A seed alone proves nothing.
        for seq in 1..=4 {
            for candidate in [false, true] {
                book.observe(delta(seq), candidate, 512, &mut buffer)
                    .unwrap();
            }
        }
        assert!(!book.matches());
        assert_eq!(buffer.count, 8);
        book.seeded(Some(3), &mut buffer);
        assert!(book.matches());
        assert!(!book.request_seed());
        for seq in 5..=12_000 {
            book.observe(delta(seq), true, 512, &mut buffer).unwrap();
            assert!(!book.matches());
            book.observe(delta(seq), false, 512, &mut buffer).unwrap();
            assert!(book.matches());
        }
        assert_eq!((buffer.count, buffer.bytes), (0, 0));
        assert_eq!((buffer.peak_count, buffer.peak_bytes), (8, 4096));
        // A hole common to both sockets must still invalidate the join.
        for seq in [12_002, 12_003] {
            for candidate in [true, false] {
                book.observe(delta(seq), candidate, 512, &mut buffer)
                    .unwrap();
            }
            assert_eq!(book.unproved(), Some("depth gap"));
        }
    }

    #[test]
    fn a_lagging_seed_needs_the_entire_prefix_and_a_common_delta() {
        for (prefix, valid) in [
            (&[4, 5, 6][..], true),
            (&[4, 6][..], false),
            (&[6][..], false),
        ] {
            let mut book = Boundary {
                acknowledged: true,
                ..Default::default()
            };
            let mut buffer = Buffer::default();
            for &seq in prefix {
                book.observe(delta(seq), false, 200, &mut buffer).unwrap();
            }
            assert!(book.request_seed());
            book.observe(delta(7), true, 200, &mut buffer).unwrap();
            book.seeded(Some(4), &mut buffer);
            assert!(!book.matches());
            book.observe(delta(7), false, 200, &mut buffer).unwrap();
            assert_eq!(book.matches(), valid);
            if valid {
                assert_eq!(book.prefix_deltas, 2)
            } else {
                assert_eq!(book.unproved(), Some("depth gap"))
            }
            assert_eq!(buffer.bytes, 0);
        }
    }

    #[test]
    fn unpaired_observations_share_the_limit_until_withdrawn() {
        let mut buffer = Buffer::default();
        let mut a = Boundary::default();
        let mut b = Boundary::default();
        a.observe(delta(1), false, Buffer::MAX_BYTES, &mut buffer)
            .unwrap();
        assert!(b.observe(delta(2), true, 1, &mut buffer).is_err());
        a.discard(&mut buffer);
        for seq in 1..=Buffer::MAX_COUNT {
            b.observe(delta(seq as u64), true, 1, &mut buffer).unwrap();
        }
        assert!(b.observe(delta(9000), true, 1, &mut buffer).is_err());
        b.discard(&mut buffer);
        assert_eq!((buffer.count, buffer.bytes), (0, 0));
    }
}
