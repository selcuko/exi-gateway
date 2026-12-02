//! What a venue's frame states, read from the frame itself and the venue's
//! documentation, never from EXI's decoders.
//!
//! Each venue module reads its own envelope: the topic a frame belongs to, the
//! families its payload carries, the trade sides it states, numeric lexemes
//! inside compound strings, and the quantities its documentation says are
//! contract counts. These facts first lived beside the venue code (pull request
//! 2431); they live here so the suite stays outside the frozen venue crate.

mod binance;
mod bybit;
mod coinbase;
mod gateio;
mod kraken;
mod kucoin;
mod mexc;
mod okx;

use exi_contract::v1;
use serde_json::Value;

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum QuantityKind {
    Trade,
    Bbo,
    Book,
    Liquidation,
    CandleVolume,
    OpenInterest,
    TickerVolume,
}

/// A quantity the venue states in contracts, to be judged after conversion.
pub struct SourceQuantity {
    pub native_symbol: String,
    pub kind: QuantityKind,
    pub lexeme: String,
}

/// A trade price stated by the venue, with its own instrument identity.
pub struct SourcePrice {
    pub native_symbol: String,
    pub lexeme: String,
}

/// The contract factors a retained catalog body states for one instrument.
pub struct QuantityFactors {
    pub native_symbol: String,
    pub canonical_symbol: String,
    pub factors: Vec<String>,
}

#[derive(Default)]
pub struct FrameFacts {
    pub topic: Option<String>,
    pub families: Vec<v1::EventFamily>,
    /// Canonical instruments independently addressed by a legacy envelope.
    pub symbols: Vec<String>,
    /// An independently recognized metadata update that states no event fact.
    pub no_publishable_facts: bool,
    /// The operator ruled this exact input handled without publication.
    pub must_not_publish: bool,
    /// A stated contract quantity needs the capture's own raw catalog.
    pub requires_contract_catalog: bool,
    pub trade_sides: Vec<v1::MarketSide>,
    /// Exact numeric lexemes embedded in compound venue strings.
    pub decimal_tokens: Vec<String>,
    pub quantities: Vec<SourceQuantity>,
    pub trade_prices: Vec<SourcePrice>,
    /// The venue documents this frame as history sent on subscription (a
    /// trade snapshot): it states predecessors but need not publish.
    pub history: bool,
}

pub type FactsError = Box<dyn std::error::Error>;

pub trait VenueFacts: Sync {
    /// The frame's envelope. A payload that is not JSON states no facts here.
    fn frame(&self, market: v1::MarketType, json: &Value) -> Result<FrameFacts, FactsError>;

    /// Only the public envelope of a binary frame, when independently known.
    fn binary_envelope(
        &self,
        _market: v1::MarketType,
        _payload: &[u8],
    ) -> Result<Option<FrameFacts>, FactsError> {
        Ok(None)
    }

    /// A native value whose units or wire conversion have no independent
    /// witness. Coincident literal membership is not evidence for those units.
    fn unestablished_value(&self, _market: v1::MarketType, _field: &str) -> bool {
        false
    }

    /// Authentic Trade/BBO input for the binary tier. Some readers leave the
    /// general family set empty while supplying their other independent facts.
    fn binary_subject(&self, market: v1::MarketType, json: &Value) -> Result<bool, FactsError> {
        let facts = self.frame(market, json)?;
        Ok(facts.history
            || facts
                .families
                .iter()
                .any(|family| matches!(family, v1::EventFamily::Trade | v1::EventFamily::Bbo)))
    }

    fn factors(
        &self,
        _market: v1::MarketType,
        _bodies: &[&[u8]],
    ) -> Result<Vec<QuantityFactors>, FactsError> {
        Ok(Vec::new())
    }

    /// The quantity kind a reported field carries when the venue states it in
    /// contracts, so the value must be judged after conversion.
    fn scaled_quantity(&self, _market: v1::MarketType, _field: &str) -> Option<QuantityKind> {
        None
    }
}

pub fn for_venue(venue: v1::ExiVenue) -> Option<&'static dyn VenueFacts> {
    match venue {
        v1::ExiVenue::Binance => Some(&binance::FACTS),
        v1::ExiVenue::Bybit => Some(&bybit::FACTS),
        v1::ExiVenue::Coinbase => Some(&coinbase::FACTS),
        v1::ExiVenue::Gateio => Some(&gateio::FACTS),
        v1::ExiVenue::Mexc => Some(&mexc::FACTS),
        v1::ExiVenue::Okx => Some(&okx::FACTS),
        v1::ExiVenue::Kraken => Some(&kraken::FACTS),
        v1::ExiVenue::Kucoin => Some(&kucoin::FACTS),
        _ => None,
    }
}

pub fn lexeme(value: &Value) -> Option<String> {
    match value {
        Value::String(text) => Some(text.clone()),
        Value::Number(number) => Some(number.to_string()),
        _ => None,
    }
}

pub fn side(value: &Value) -> Option<v1::MarketSide> {
    match value.as_str()? {
        "buy" | "Buy" => Some(v1::MarketSide::Buy),
        "sell" | "Sell" => Some(v1::MarketSide::Sell),
        _ => None,
    }
}

pub fn quantity(out: &mut FrameFacts, symbol: &str, kind: QuantityKind, value: &Value) {
    if let Some(lexeme) = lexeme(value) {
        out.quantities.push(SourceQuantity {
            native_symbol: symbol.to_owned(),
            kind,
            lexeme,
        });
    }
}

pub fn trade_price(out: &mut FrameFacts, symbol: &str, value: &Value) {
    if let Some(lexeme) = lexeme(value) {
        out.trade_prices.push(SourcePrice {
            native_symbol: symbol.to_owned(),
            lexeme,
        });
    }
}
