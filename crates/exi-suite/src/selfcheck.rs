//! Each applicable rule must report its planted defect in real decoded frames
//! or catalog output. A missed defect fails the run; a capture with no subject
//! for a control is reported as not judged.
//!
//! The controls cover representative failures, not every defect or integrity
//! guard. They alter no retained capture or expected-output artifact.

use crate::decimal::{first_price, rewrite, Decimal};
use crate::evidence::Corpus;
use crate::replay::{FrameView, Pass, Replay};
use crate::rules::{self, Judgement, Rule};
use exi_contract::v1;
use v1::normalized_event_payload::Payload as P;

pub enum Change {
    /// Change one event; false when the event is not a subject.
    Event {
        apply: fn(&mut v1::NormalizedMarketEvent, &FrameView) -> bool,
        /// Take the last subject rather than the first, so a chain has a past.
        from_end: bool,
    },
    /// Remove every event of the first topic that publishes.
    SilenceTopic,
    /// Turn the first decoded frame into a refusal.
    Refuse,
    /// Omit one recorded frame while retaining the capture's own stream counts.
    OmitFrame,
    /// Omit a demanded instrument from the real decoded catalog.
    OmitCatalogInstrument,
    /// Publish a real decoded trade on an input ruled handled without events.
    PublishSkipped,
}

pub struct Mutation {
    pub name: &'static str,
    pub rule: Rule,
    pub change: Change,
    /// Only a capture that recorded its demand can judge this rule.
    pub needs_recorded_demand: bool,
}

pub enum Outcome {
    Caught { corpus: String, new_findings: usize },
    Missed { corpus: String },
    NoSubject,
}

pub fn plant_unstated_digit(event: &mut v1::NormalizedMarketEvent) -> bool {
    first_price(event).is_some_and(|price| {
        rewrite(price, |value| {
            Some(Decimal {
                unscaled: value.unscaled.checked_mul(10)?.checked_add(7)?,
                scale: value.scale.checked_add(1)?,
            })
        })
    })
}

fn unstated_digit(event: &mut v1::NormalizedMarketEvent, _: &FrameView) -> bool {
    plant_unstated_digit(event)
}

fn thousandfold(event: &mut v1::NormalizedMarketEvent, _: &FrameView) -> bool {
    first_price(event)
        .is_some_and(|price| rewrite(price, |value| value.multiply(Decimal::integer(1000))))
}

fn swap_price_and_quantity(event: &mut v1::NormalizedMarketEvent, _: &FrameView) -> bool {
    let Some(P::Trade(trade)) = event
        .payload
        .as_mut()
        .and_then(|payload| payload.payload.as_mut())
    else {
        return false;
    };
    let (Some(price), Some(quantity)) = (
        trade.price.as_ref().and_then(Decimal::from_contract),
        trade.quantity.as_ref().and_then(Decimal::from_contract),
    ) else {
        return false;
    };
    // A swap is visible only where the two differ by more than the band.
    let apart = quantity
        .multiply(Decimal::integer(2))
        .and_then(|doubled| doubled.compare(&price))
        == Some(std::cmp::Ordering::Less);
    if !apart {
        return false;
    }
    std::mem::swap(&mut trade.price, &mut trade.quantity);
    true
}

fn currency_funding(event: &mut v1::NormalizedMarketEvent, _: &FrameView) -> bool {
    let rate = match event
        .payload
        .as_mut()
        .and_then(|payload| payload.payload.as_mut())
    {
        Some(P::FundingRate(rate)) => rate.rate.as_mut(),
        Some(P::MarkPrice(mark)) => mark.funding_rate.as_mut(),
        _ => None,
    };
    rate.is_some_and(|rate| {
        rewrite(rate, |value| {
            (value.unscaled != 0)
                .then(|| value.multiply(Decimal::integer(100_000)))
                .flatten()
        })
    })
}

fn time_unit_slip(event: &mut v1::NormalizedMarketEvent, _: &FrameView) -> bool {
    event
        .source_timestamps
        .first_mut()
        .is_some_and(|timestamp| match timestamp.epoch_value.checked_mul(1000) {
            Some(value) => {
                timestamp.epoch_value = value;
                true
            }
            None => false,
        })
}

fn receive_shift(event: &mut v1::NormalizedMarketEvent, _: &FrameView) -> bool {
    event.receive_timestamp.as_mut().is_some_and(|timestamp| {
        timestamp.epoch_value = timestamp.epoch_value.saturating_add(1);
        true
    })
}

fn foreign_symbol(event: &mut v1::NormalizedMarketEvent, _: &FrameView) -> bool {
    event
        .feed_key
        .as_mut()
        .and_then(|key| key.instrument.as_mut())
        .is_some_and(|instrument| {
            instrument.venue_symbol = "NOSUCHSYMBOL".to_owned();
            true
        })
}

fn foreign_family(event: &mut v1::NormalizedMarketEvent, _: &FrameView) -> bool {
    let is_trade = matches!(
        event
            .payload
            .as_ref()
            .and_then(|payload| payload.payload.as_ref()),
        Some(P::Trade(_))
    );
    match event.feed_key.as_mut() {
        Some(key) if is_trade => {
            key.family = v1::EventFamily::Bbo as i32;
            true
        }
        _ => false,
    }
}

fn foreign_predecessor(event: &mut v1::NormalizedMarketEvent, _: &FrameView) -> bool {
    match event.source_sequence_previous {
        Some(previous) => match previous.checked_add(1_000_000_007) {
            Some(changed) => {
                event.source_sequence_previous = Some(changed);
                true
            }
            None => false,
        },
        None => false,
    }
}

fn foreign_trade_id(event: &mut v1::NormalizedMarketEvent, _: &FrameView) -> bool {
    match event
        .payload
        .as_mut()
        .and_then(|payload| payload.payload.as_mut())
    {
        Some(P::Trade(trade)) if trade.trade_id.as_deref().is_some_and(|id| !id.is_empty()) => {
            trade.trade_id = Some("no-such-trade".to_owned());
            true
        }
        _ => false,
    }
}

fn flipped_side(event: &mut v1::NormalizedMarketEvent, view: &FrameView) -> bool {
    let mut stated = view.facts.trade_sides.clone();
    stated.dedup();
    if stated.len() != 1 {
        return false;
    }
    match event
        .payload
        .as_mut()
        .and_then(|payload| payload.payload.as_mut())
    {
        Some(P::Trade(trade)) => {
            let flipped = match trade.side() {
                v1::MarketSide::Buy => v1::MarketSide::Sell,
                v1::MarketSide::Sell => v1::MarketSide::Buy,
                _ => return false,
            };
            trade.side = flipped as i32;
            true
        }
        _ => false,
    }
}

fn crossed_bbo(event: &mut v1::NormalizedMarketEvent, _: &FrameView) -> bool {
    match event
        .payload
        .as_mut()
        .and_then(|payload| payload.payload.as_mut())
    {
        Some(P::Bbo(bbo)) if bbo.bid_price.is_some() && bbo.ask_price.is_some() => {
            std::mem::swap(&mut bbo.bid_price, &mut bbo.ask_price);
            bbo.bid_price != bbo.ask_price
        }
        _ => false,
    }
}

fn inverted_candle(event: &mut v1::NormalizedMarketEvent, _: &FrameView) -> bool {
    match event
        .payload
        .as_mut()
        .and_then(|payload| payload.payload.as_mut())
    {
        Some(P::Kline(kline)) if kline.high.is_some() && kline.high != kline.low => {
            std::mem::swap(&mut kline.high, &mut kline.low);
            true
        }
        _ => false,
    }
}

fn undemanded_parameters(event: &mut v1::NormalizedMarketEvent, _: &FrameView) -> bool {
    let Some(parameters) = event
        .feed_key
        .as_mut()
        .and_then(|key| key.parameters.as_mut())
    else {
        return false;
    };
    if let Some(levels) = parameters.depth_levels.as_mut() {
        *levels = levels.saturating_add(1);
        return true;
    }
    if parameters.interval.is_some() {
        parameters.interval = Some("7m".to_owned());
        return true;
    }
    false
}

fn epoch_zero(event: &mut v1::NormalizedMarketEvent, _: &FrameView) -> bool {
    event.connection_epoch = 0;
    true
}

pub fn mutations() -> Vec<Mutation> {
    let event = |apply: fn(&mut v1::NormalizedMarketEvent, &FrameView) -> bool| Change::Event {
        apply,
        from_end: false,
    };
    vec![
        Mutation {
            name: "a recorded frame is omitted",
            rule: Rule::Provenance,
            change: Change::OmitFrame,
            needs_recorded_demand: true,
        },
        Mutation {
            name: "a demanded instrument is missing from the catalog",
            rule: Rule::Catalog,
            change: Change::OmitCatalogInstrument,
            needs_recorded_demand: true,
        },
        Mutation {
            name: "the decoder refuses a frame",
            rule: Rule::Decode,
            change: Change::Refuse,
            needs_recorded_demand: false,
        },
        Mutation {
            name: "a topic publishes nothing",
            rule: Rule::Coverage,
            change: Change::SilenceTopic,
            needs_recorded_demand: false,
        },
        Mutation {
            name: "a skipped classification publishes a trade",
            rule: Rule::Coverage,
            change: Change::PublishSkipped,
            needs_recorded_demand: false,
        },
        Mutation {
            name: "a trade under another family",
            rule: Rule::Family,
            change: event(foreign_family),
            needs_recorded_demand: false,
        },
        Mutation {
            name: "a symbol no frame states",
            rule: Rule::Symbol,
            change: event(foreign_symbol),
            needs_recorded_demand: false,
        },
        Mutation {
            name: "a price with a digit no frame states",
            rule: Rule::Value,
            change: event(unstated_digit),
            needs_recorded_demand: false,
        },
        Mutation {
            name: "a trade id no frame states",
            rule: Rule::Identity,
            change: event(foreign_trade_id),
            needs_recorded_demand: false,
        },
        Mutation {
            name: "a trade side the frame does not state",
            rule: Rule::Identity,
            change: event(flipped_side),
            needs_recorded_demand: false,
        },
        Mutation {
            name: "a predecessor no chain states",
            rule: Rule::Chain,
            change: Change::Event {
                apply: foreign_predecessor,
                from_end: true,
            },
            needs_recorded_demand: false,
        },
        Mutation {
            name: "a venue time read in the wrong unit",
            rule: Rule::Time,
            change: event(time_unit_slip),
            needs_recorded_demand: false,
        },
        Mutation {
            name: "a receive time the frame was not given",
            rule: Rule::Time,
            change: event(receive_shift),
            needs_recorded_demand: false,
        },
        Mutation {
            name: "an interval or depth that was not demanded",
            rule: Rule::Parameters,
            change: event(undemanded_parameters),
            needs_recorded_demand: true,
        },
        Mutation {
            name: "a price a thousand times too large",
            rule: Rule::Magnitude,
            change: event(thousandfold),
            needs_recorded_demand: false,
        },
        Mutation {
            name: "a trade's price and quantity swapped",
            rule: Rule::Magnitude,
            change: event(swap_price_and_quantity),
            needs_recorded_demand: false,
        },
        Mutation {
            name: "a funding rate in currency units",
            rule: Rule::Magnitude,
            change: event(currency_funding),
            needs_recorded_demand: false,
        },
        Mutation {
            name: "a BBO with its sides swapped",
            rule: Rule::Book,
            change: event(crossed_bbo),
            needs_recorded_demand: false,
        },
        Mutation {
            name: "a candle with its high and low swapped",
            rule: Rule::Book,
            change: event(inverted_candle),
            needs_recorded_demand: false,
        },
        Mutation {
            name: "an event the wire contract refuses",
            rule: Rule::Contract,
            change: event(epoch_zero),
            needs_recorded_demand: false,
        },
    ]
}

/// The recorded pass with one defect, or `None` when the capture has no subject.
fn mutate(mutation: &Mutation, replay: &Replay) -> Option<Pass> {
    let mut pass = replay.recorded.clone();
    match &mutation.change {
        Change::OmitFrame => {
            let index = pass
                .frames
                .iter()
                .position(|decoded| replay.views[decoded.frame].facts.topic.is_some())?;
            pass.frames.remove(index);
            Some(pass)
        }
        Change::OmitCatalogInstrument => None,
        Change::PublishSkipped => {
            let trade = pass.frames.iter().find_map(|decoded| {
                decoded
                    .result
                    .as_ref()
                    .ok()?
                    .iter()
                    .find(|event| {
                        matches!(
                            event
                                .payload
                                .as_ref()
                                .and_then(|payload| payload.payload.as_ref()),
                            Some(P::Trade(_))
                        )
                    })
                    .cloned()
            })?;
            let skipped = pass.frames.iter_mut().find(|decoded| {
                replay.views[decoded.frame].facts.must_not_publish
                    && decoded.result.as_ref().is_ok_and(Vec::is_empty)
            })?;
            skipped.result = Ok(vec![trade]);
            Some(pass)
        }
        Change::Refuse => {
            let decoded = pass.frames.iter_mut().find(|decoded| {
                decoded
                    .result
                    .as_ref()
                    .is_ok_and(|events| !events.is_empty())
            })?;
            decoded.result = Err("refused by the self-check".to_owned());
            Some(pass)
        }
        Change::SilenceTopic => {
            let topic = pass.frames.iter().find_map(|decoded| {
                let view = &replay.views[decoded.frame];
                match (&decoded.result, &view.facts.topic) {
                    (Ok(events), Some(topic)) if !events.is_empty() && !view.facts.history => {
                        Some(topic.clone())
                    }
                    _ => None,
                }
            })?;
            for decoded in &mut pass.frames {
                if replay.views[decoded.frame].facts.topic.as_ref() == Some(&topic) {
                    if let Ok(events) = &mut decoded.result {
                        events.clear();
                    }
                }
            }
            Some(pass)
        }
        Change::Event { apply, from_end } => {
            let order: Vec<usize> = if *from_end {
                (0..pass.frames.len()).rev().collect()
            } else {
                (0..pass.frames.len()).collect()
            };
            for position in order {
                let view = &replay.views[pass.frames[position].frame];
                let Ok(events) = &mut pass.frames[position].result else {
                    continue;
                };
                let indices: Vec<usize> = if *from_end {
                    (0..events.len()).rev().collect()
                } else {
                    (0..events.len()).collect()
                };
                for index in indices {
                    let mut candidate = events[index].clone();
                    if apply(&mut candidate, view) {
                        events[index] = candidate;
                        return Some(pass);
                    }
                }
            }
            None
        }
    }
}

fn omitted_catalog_instrument(replay: &Replay) -> Option<Judgement> {
    let catalog = replay.catalog.as_ref()?.as_ref().ok()?;
    let instrument = replay.demand.iter().find_map(|feed| {
        feed.instrument.as_ref().filter(|instrument| {
            catalog
                .instruments
                .iter()
                .any(|record| record.instrument.as_ref() == Some(*instrument))
        })
    })?;
    let mut changed = catalog.clone();
    changed
        .instruments
        .retain(|record| record.instrument.as_ref() != Some(instrument));
    let changed = Ok(changed);
    let mut judged = Judgement::default();
    rules::catalog_rules(Some(&changed), &replay.demand, &mut judged);
    Some(judged)
}

/// Run every mutation against the smallest capture that has a subject for it.
pub fn run(captures: &[(Corpus, Replay, Judgement)]) -> Vec<(Mutation, Outcome)> {
    let mut order: Vec<usize> = (0..captures.len()).collect();
    order.sort_by_key(|&index| captures[index].0.frames.len());
    let mut results = Vec::new();
    for mutation in mutations() {
        let mut outcome = Outcome::NoSubject;
        for &index in &order {
            let (corpus, replay, baseline) = &captures[index];
            if mutation.needs_recorded_demand && corpus.recorded_demand.is_none() {
                continue;
            }
            let judged = match mutation.change {
                Change::OmitCatalogInstrument => omitted_catalog_instrument(replay),
                _ => mutate(&mutation, replay).map(|pass| rules::judge(corpus, replay, &pass)),
            };
            let Some(judged) = judged else {
                continue;
            };
            let before = baseline.count(mutation.rule);
            let after = judged.count(mutation.rule);
            let name = corpus.name();
            outcome = if after > before {
                Outcome::Caught {
                    corpus: name,
                    new_findings: after - before,
                }
            } else {
                Outcome::Missed { corpus: name }
            };
            break;
        }
        results.push((mutation, outcome));
    }
    results
}
