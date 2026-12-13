//! Drive EXI's venue decoders over retained frames.
//!
//! Each capture is decoded twice. The recorded pass keeps the capture's own
//! connection epochs, so a value stated earlier in the same epoch may carry.
//! The fresh pass starts a new epoch before every frame, so nothing may carry;
//! it is a probe of the decoder's epoch handling, not evidence that a live
//! reconnect occurred.

use crate::decimal::Decimal;
use crate::evidence::{Corpus, CorpusKind, Fallible};
use crate::facts::{self, FrameFacts, QuantityFactors};
use exi_contract::v1;
use exi_venues::venue::RawVenueFrame;
use exi_venues::venue_registry;
use serde_json::Value;
use std::collections::BTreeSet;

/// The depth product declared when a legacy capture's topics name none.
const DEFAULT_DEPTH_LEVELS: u32 = 20;

/// What one frame states, read once from its bytes.
#[derive(Default, Clone)]
pub struct FrameTokens {
    pub decimals: Vec<Decimal>,
    pub decimal_keys: BTreeSet<(i128, u32)>,
    pub strings: BTreeSet<String>,
    /// Every string and number as itself, for facts copied rather than computed.
    pub identities: BTreeSet<String>,
    /// Every instant the frame could be stating, in nanoseconds: each number
    /// read as seconds, milliseconds, microseconds or nanoseconds, and each
    /// RFC 3339 string.
    pub instants_ns: BTreeSet<i128>,
}

pub struct FrameView {
    pub json: bool,
    pub tokens: FrameTokens,
    pub facts: FrameFacts,
    pub input_unavailable: Option<InputUnavailable>,
}

#[derive(Debug, Clone, Copy)]
pub enum InputUnavailable {
    ContractCatalog,
}

impl InputUnavailable {
    pub fn detail(self) -> &'static str {
        match self {
            Self::ContractCatalog => "required raw contract catalog was not retained",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum PassKind {
    Recorded,
    Fresh,
}

impl PassKind {
    pub fn label(self) -> &'static str {
        match self {
            Self::Recorded => "recorded epochs",
            Self::Fresh => "fresh epoch per frame",
        }
    }
}

#[derive(Clone)]
pub struct Decoded {
    pub frame: usize,
    /// The scope values may carry within: a recorded (session, epoch), or the
    /// frame itself in the fresh pass.
    pub scope: (u64, u64),
    pub receive: v1::Timestamp,
    pub result: Result<Vec<v1::NormalizedMarketEvent>, String>,
}

#[derive(Clone)]
pub struct Pass {
    pub kind: PassKind,
    pub frames: Vec<Decoded>,
}

pub struct Replay {
    pub views: Vec<FrameView>,
    pub demand: Vec<v1::FeedKey>,
    pub demand_label: String,
    pub factors: Vec<QuantityFactors>,
    /// What the retained catalog bodies decoded to, when the capture has any.
    pub catalog: Option<Result<v1::CatalogSnapshot, String>>,
    pub recorded: Pass,
    pub fresh: Pass,
}

pub fn collect_tokens(value: &Value, out: &mut FrameTokens) {
    match value {
        Value::String(text) => {
            out.strings.insert(text.clone());
            out.identities.insert(text.clone());
            if let Some(decimal) = Decimal::parse(text) {
                out.identities.insert(decimal.render());
                add_decimal(out, decimal);
            }
            if let Ok(instant) =
                time::OffsetDateTime::parse(text, &time::format_description::well_known::Rfc3339)
            {
                out.instants_ns.insert(instant.unix_timestamp_nanos());
            }
        }
        Value::Number(number) => {
            let literal = number.to_string();
            out.strings.insert(literal.clone());
            out.identities.insert(literal.clone());
            if let Some(decimal) = Decimal::parse(&literal) {
                out.identities.insert(decimal.render());
                add_decimal(out, decimal);
            }
        }
        Value::Array(values) => {
            for value in values {
                collect_tokens(value, out);
            }
        }
        Value::Object(fields) => {
            for value in fields.values() {
                collect_tokens(value, out);
            }
        }
        Value::Null | Value::Bool(_) => {}
    }
}

pub fn add_decimal(out: &mut FrameTokens, decimal: Decimal) {
    out.decimal_keys.insert(decimal.rounded_financial().key());
    out.decimals.push(decimal);
    // The number read as seconds, milliseconds, microseconds and nanoseconds:
    // its count of 10^-9, 10^-6, 10^-3 and 1 units is that instant in
    // nanoseconds.
    for exponent in [9_u32, 6, 3, 0] {
        if let Some(nanos) = decimal.exact_units(exponent) {
            out.instants_ns.insert(nanos);
        }
    }
}

fn view(corpus: &Corpus, payload: &[u8]) -> FrameView {
    let (mut view, _) = read_view(corpus, payload);
    if view.json {
        for token in &view.facts.decimal_tokens {
            if let Some(decimal) = Decimal::parse(token) {
                add_decimal(&mut view.tokens, decimal);
            }
        }
    }
    view
}

/// Raw JSON tokens and venue facts, before decode adds compound-string tokens.
pub fn read_view(corpus: &Corpus, payload: &[u8]) -> (FrameView, Result<Option<String>, String>) {
    let json = serde_json::from_slice::<Value>(payload).ok();
    let mut tokens = FrameTokens::default();
    let mut facts = FrameFacts::default();
    let mut ruled_skip = Ok(None);
    if let Some(json) = &json {
        collect_tokens(json, &mut tokens);
        if let Some(venue) = facts::for_venue(corpus.venue) {
            // A frame whose envelope the venue module cannot read states no
            // facts; its families and topic are then not judged.
            match venue.frame(corpus.market, json) {
                Ok(read) => facts = read,
                Err(error) => ruled_skip = Err(error.to_string()),
            }
        }
        if facts.must_not_publish {
            ruled_skip = json.get("data").unwrap_or(json)["s"]
                .as_str()
                .map(|symbol| Some(symbol.to_owned()))
                .ok_or_else(|| "ruled skipped input has no source instrument".to_owned());
        }
    } else if let Some(venue) = facts::for_venue(corpus.venue) {
        facts = venue
            .binary_envelope(corpus.market, payload)
            .ok()
            .flatten()
            .unwrap_or_default();
    }
    let input_unavailable = (facts.requires_contract_catalog && corpus.catalogs.is_empty())
        .then_some(InputUnavailable::ContractCatalog);
    (
        FrameView {
            json: json.is_some(),
            tokens,
            facts,
            input_unavailable,
        },
        ruled_skip,
    )
}

/// Missing prerequisites stated by raw market facts, shared by both tiers.
pub fn capture_input_unavailable(views: &[FrameView]) -> Option<InputUnavailable> {
    views.iter().find_map(|view| view.input_unavailable)
}

/// Depth levels a topic names, where the venue puts them in the topic.
fn depth_levels_of_topic(topic: &str) -> Option<u32> {
    if let Some(rest) = topic.strip_prefix("orderbook.") {
        if let Some((levels, _)) = rest.split_once('.') {
            if let Ok(levels) = levels.parse() {
                return Some(levels);
            }
        }
    }
    if let Some(position) = topic.find("@depth") {
        let digits: String = topic[position + "@depth".len()..]
            .chars()
            .take_while(char::is_ascii_digit)
            .collect();
        if let Ok(levels) = digits.parse() {
            return Some(levels);
        }
    }
    None
}

/// The subjects independently addressed by a legacy capture's envelopes.
fn implied_demand(corpus: &Corpus, views: &[FrameView]) -> (Vec<v1::FeedKey>, String) {
    let mut subjects: BTreeSet<(String, i32)> = BTreeSet::new();
    for view in views {
        for symbol in &view.facts.symbols {
            for family in &view.facts.families {
                subjects.insert((symbol.clone(), *family as i32));
            }
        }
    }
    let mut levels: BTreeSet<u32> = views
        .iter()
        .filter_map(|view| view.facts.topic.as_deref())
        .filter_map(depth_levels_of_topic)
        .collect();
    let defaulted = levels.is_empty();
    if defaulted {
        levels.insert(DEFAULT_DEPTH_LEVELS);
    }
    let level = levels
        .iter()
        .next()
        .copied()
        .unwrap_or(DEFAULT_DEPTH_LEVELS);
    let feeds = subjects
        .iter()
        .map(|(symbol, family)| {
            let family = v1::EventFamily::try_from(*family).unwrap_or(v1::EventFamily::Unspecified);
            let parameters = if family == v1::EventFamily::DepthDelta {
                v1::FeedParameters {
                    depth_levels: Some(level),
                    ..Default::default()
                }
            } else {
                v1::FeedParameters::default()
            };
            v1::FeedKey {
                instrument: Some(v1::InstrumentIdentity {
                    instrument_id: exi_contract::format_instrument_id(
                        corpus.venue,
                        corpus.market,
                        symbol,
                    ),
                    venue: corpus.venue as i32,
                    market_type: corpus.market as i32,
                    venue_symbol: symbol.clone(),
                }),
                family: family as i32,
                parameters: Some(parameters),
            }
        })
        .collect::<Vec<_>>();
    let described = levels
        .iter()
        .map(u32::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    let label = format!(
        "{} feeds independently addressed by the frames, depth delta at {described} levels{}",
        feeds.len(),
        if defaulted {
            " (declared default: the capture's topics name none)"
        } else {
            ""
        }
    );
    (feeds, label)
}

fn decode_pass(corpus: &Corpus, demand: &[v1::FeedKey], kind: PassKind) -> Fallible<Pass> {
    let venue = venue_registry::venue(corpus.venue).ok_or("venue has no adapter")?;
    let mut decoder = venue.decoder(corpus.market);
    decoder.retain_feeds(demand);
    let mut frames = Vec::with_capacity(corpus.frames.len());
    for (index, frame) in corpus.frames.iter().enumerate() {
        let (scope, epoch) = match kind {
            PassKind::Recorded => (frame.connection, frame.connection.1),
            PassKind::Fresh => {
                let epoch = u64::try_from(index)?
                    .checked_add(1)
                    .ok_or("probe epoch overflow")?;
                ((0, epoch), epoch)
            }
        };
        let result = match RawVenueFrame::new(
            corpus.venue,
            corpus.market,
            epoch,
            &frame.receive,
            &frame.payload,
        ) {
            Err(error) => Err(format!("the frame could not be constructed: {error}")),
            Ok(raw) => decoder
                .decode(raw)
                .map(|events| {
                    events
                        .iter()
                        .map(|event| event.contract().clone())
                        .collect()
                })
                .map_err(|error| error.to_string()),
        };
        frames.push(Decoded {
            frame: index,
            scope,
            receive: frame.receive.clone(),
            result,
        });
    }
    Ok(Pass { kind, frames })
}

fn normalize_recorded_demand(corpus: &Corpus, feeds: &[v1::FeedKey]) -> (Vec<v1::FeedKey>, String) {
    let mut demand = feeds.to_vec();
    let kraken_full_book =
        corpus.venue == v1::ExiVenue::Kraken && corpus.market == v1::MarketType::Futures;
    if kraken_full_book {
        // Older captures requested EXI's former 1,000-level view.
        // Their raw Kraken bytes are replayed as the native-full
        // product; the retained demand remains historical evidence.
        for feed in &mut demand {
            if matches!(
                feed.family(),
                v1::EventFamily::DepthDelta | v1::EventFamily::DepthSnapshot
            ) {
                feed.parameters = Some(v1::FeedParameters {
                    depth_extent: Some(v1::DepthExtent::NativeFull as i32),
                    ..Default::default()
                });
            }
        }
    }
    let label = if kraken_full_book {
        format!(
            "{} recorded feeds; Kraken book replayed native-full",
            feeds.len()
        )
    } else {
        format!("{} feeds recorded by the capture", feeds.len())
    };
    (demand, label)
}

pub fn capture_demand_with_views(
    corpus: &Corpus,
    views: &[FrameView],
) -> (Vec<v1::FeedKey>, String) {
    match &corpus.recorded_demand {
        Some(feeds) => normalize_recorded_demand(corpus, feeds),
        None => implied_demand(corpus, views),
    }
}

/// Demand from the manifest or the suite's envelope readers, shared by both
/// tiers. A legacy payload with no independent address gives no demand.
pub fn capture_demand(corpus: &Corpus) -> Vec<v1::FeedKey> {
    if let Some(feeds) = &corpus.recorded_demand {
        return normalize_recorded_demand(corpus, feeds).0;
    }
    let views: Vec<FrameView> = corpus
        .frames
        .iter()
        .map(|frame| view(corpus, &frame.payload))
        .collect();
    implied_demand(corpus, &views).0
}

pub fn replay(corpus: &Corpus) -> Fallible<Replay> {
    let views: Vec<FrameView> = corpus
        .frames
        .iter()
        .map(|frame| view(corpus, &frame.payload))
        .collect();
    let venue = venue_registry::venue(corpus.venue).ok_or("venue has no adapter")?;
    let (demand, demand_label) = capture_demand_with_views(corpus, &views);
    let bodies: Vec<&[u8]> = corpus.catalogs.iter().map(Vec::as_slice).collect();
    let factors = match facts::for_venue(corpus.venue) {
        Some(venue) if !bodies.is_empty() => venue.factors(corpus.market, &bodies)?,
        _ => Vec::new(),
    };
    let catalog = match (&corpus.catalog_time, bodies.is_empty()) {
        (Some(time), false) => Some(
            venue
                .decode_catalog(corpus.market, &bodies, time.clone())
                .map_err(|error| error.to_string()),
        ),
        _ => None,
    };
    let (recorded, fresh) = if corpus.kind == CorpusKind::RestSupplement {
        let empty = |kind| Pass {
            kind,
            frames: Vec::new(),
        };
        (empty(PassKind::Recorded), empty(PassKind::Fresh))
    } else {
        (
            decode_pass(corpus, &demand, PassKind::Recorded)?,
            decode_pass(corpus, &demand, PassKind::Fresh)?,
        )
    };
    Ok(Replay {
        views,
        demand,
        demand_label,
        factors,
        catalog,
        recorded,
        fresh,
    })
}
