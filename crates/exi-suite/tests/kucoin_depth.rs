//! Cases over the synthetic set `corpora/kucoin/deterministic/`.
//!
//! The set is hand-authored in KuCoin's documented public shapes and holds no
//! captured or production facts. A KuCoin catalog is process-wide, so these
//! cases run in a test binary of their own, where no retained catalog is
//! loaded over the set's catalog.

use exi_contract::v1;
use exi_venues::venue::declaration::{DepthContinuity, StaleDeltaRule};
use exi_venues::venue::{RawVenueFrame, VenueFrameDecoder};
use exi_venues::venue_registry;
use std::path::Path;

fn deterministic_fixture(name: &str) -> Vec<u8> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../corpora/kucoin/deterministic")
        .join(name);
    std::fs::read(&path).unwrap_or_else(|error| panic!("{} is readable: {error}", path.display()))
}

fn receive_timestamp() -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: 1_700_000_000_000,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Receive as i32,
    }
}

fn install_spot_catalog() {
    venue_registry::kucoin::decode_catalog(
        v1::MarketType::Spot,
        &deterministic_fixture("spot-catalog.json"),
        receive_timestamp(),
    )
    .expect("the synthetic KuCoin Spot catalog decodes");
}

fn decode_spot_depth(name: &str) -> v1::NormalizedMarketEvent {
    let payload = deterministic_fixture(name);
    let received = receive_timestamp();
    let frame = RawVenueFrame::new(
        v1::ExiVenue::Kucoin,
        v1::MarketType::Spot,
        1,
        &received,
        &payload,
    )
    .expect("the synthetic KuCoin Spot frame satisfies the raw-frame contract");
    let mut decoder = venue_registry::kucoin::KucoinFrameDecoder;
    let mut events = decoder
        .decode(frame)
        .unwrap_or_else(|error| panic!("{name} decodes: {error}"))
        .into_iter()
        .map(exi_venues::UnsequencedMarketEvent::into_contract)
        .collect::<Vec<_>>();
    assert_eq!(events.len(), 1, "{name} carries one KuCoin depth event");
    events.pop().expect("the depth event was collected")
}

fn depth_delta(event: &v1::NormalizedMarketEvent) -> &v1::DepthDeltaPayload {
    match event
        .payload
        .as_ref()
        .and_then(|payload| payload.payload.as_ref())
    {
        Some(v1::normalized_event_payload::Payload::DepthDelta(delta)) => delta,
        other => panic!("expected a depth delta, got {other:?}"),
    }
}

fn decimal_text(value: &v1::ExactDecimal) -> String {
    exi_venues::venue::format_venue_decimal(value).expect("the fixture decimal is exact")
}

fn levels(levels: &[v1::DepthLevel]) -> Vec<(String, String)> {
    levels
        .iter()
        .map(|level| {
            (
                decimal_text(
                    level
                        .price
                        .as_ref()
                        .expect("a depth level states its price"),
                ),
                decimal_text(
                    level
                        .quantity
                        .as_ref()
                        .expect("a depth level states its quantity"),
                ),
            )
        })
        .collect()
}

/// Rule: KuCoin states a spot depth change with price 0 as a sequence-only
/// update, so its book keeps the message's sequence and gains no level from
/// that row.
/// Owner: the KuCoin spot public frame decoder.
/// Interface: `KucoinFrameDecoder::decode` after the synthetic Spot catalog
/// installs its wire symbols.
/// Inputs: `corpora/kucoin/deterministic/spot_level2_price_zero.json`, a
/// documented level 2 update whose first ask row states price 0 and size 0.
/// Must observe: the message's `sequenceStart` and `sequenceEnd` survive, and
/// its bids and asks hold only the two priced rows.
/// Proof limit: decoding of a hand-authored fixture; no KuCoin connection is
/// opened. KuCoin's page:
/// https://www.kucoin.com/docs-new/3470068w0.md
#[test]
fn kucoin_spot_price_zero_change_is_a_sequence_only_update() {
    install_spot_catalog();
    let event = decode_spot_depth("spot_level2_price_zero.json");
    let delta = depth_delta(&event);
    assert_eq!(
        levels(&delta.bid_levels),
        [("2699.99".to_owned(), "2.5".to_owned())],
        "the priced bid survives the price-0 ask row"
    );
    assert_eq!(
        levels(&delta.ask_levels),
        [("2700.55".to_owned(), "1.852509".to_owned())],
        "the price-0 ask row emits no level"
    );
    assert_eq!(event.source_sequence_first, Some(23_311_897_485));
    assert_eq!(event.source_sequence_last, Some(23_311_897_487));
}

/// Rule: a spot depth message whose every change row states price 0 still
/// advances the book's sequence and changes no level.
/// Owner: the KuCoin spot public frame decoder.
/// Interface: `KucoinFrameDecoder::decode` after the synthetic Spot catalog
/// installs its wire symbols.
/// Inputs: `corpora/kucoin/deterministic/spot_level2_sequence_only.json`, a
/// documented level 2 update whose ask and bid rows both state price 0.
/// Must observe: a depth delta with no bid or ask level and the message's
/// `sequenceStart` and `sequenceEnd`.
/// Proof limit: decoding of a hand-authored fixture; no KuCoin connection is
/// opened. KuCoin's page:
/// https://www.kucoin.com/docs-new/3470068w0.md
#[test]
fn kucoin_spot_sequence_only_frame_keeps_its_sequence() {
    install_spot_catalog();
    let event = decode_spot_depth("spot_level2_sequence_only.json");
    let delta = depth_delta(&event);
    assert!(delta.bid_levels.is_empty(), "no bid level is emitted");
    assert!(delta.ask_levels.is_empty(), "no ask level is emitted");
    assert_eq!(event.source_sequence_first, Some(23_311_897_488));
    assert_eq!(event.source_sequence_last, Some(23_311_897_489));
}

/// Rule: a spot depth change row carries its own sequence beside its price
/// and size, so the emitted level states it and the join can discard a row
/// the seed already contains.
/// Owner: the KuCoin spot public frame decoder.
/// Interface: `KucoinFrameDecoder::decode` after the synthetic Spot catalog
/// installs its wire symbols.
/// Inputs: `corpora/kucoin/deterministic/spot_level2_row_sequences.json`, a
/// documented level 2 update whose priced rows carry distinct row sequences.
/// Must observe: each emitted bid and ask level carries its row's sequence,
/// with its price and quantity, and the message's `sequenceStart` and
/// `sequenceEnd`.
/// Proof limit: decoding of a hand-authored fixture; no KuCoin connection is
/// opened. KuCoin's page:
/// https://www.kucoin.com/docs-new/3470068w0.md
#[test]
fn kucoin_spot_change_rows_carry_their_own_sequences() {
    install_spot_catalog();
    let event = decode_spot_depth("spot_level2_row_sequences.json");
    let delta = depth_delta(&event);
    assert_eq!(
        levels(&delta.bid_levels),
        [
            ("2699.99".to_owned(), "2.5".to_owned()),
            ("2699.9".to_owned(), "1".to_owned())
        ]
    );
    assert_eq!(
        delta
            .bid_levels
            .iter()
            .map(|level| level.source_sequence)
            .collect::<Vec<_>>(),
        [Some(23_311_897_485), Some(23_311_897_486)]
    );
    assert_eq!(
        levels(&delta.ask_levels),
        [
            ("2700.55".to_owned(), "1.852509".to_owned()),
            ("2701.1".to_owned(), "2.25".to_owned())
        ]
    );
    assert_eq!(
        delta
            .ask_levels
            .iter()
            .map(|level| level.source_sequence)
            .collect::<Vec<_>>(),
        [Some(23_311_897_485), Some(23_311_897_486)]
    );
    assert_eq!(event.source_sequence_first, Some(23_311_897_485));
    assert_eq!(event.source_sequence_last, Some(23_311_897_486));
}

fn spot_seed_feed() -> v1::FeedKey {
    exi_contract::parse_feed_id("feed://kucoin/spot/ETHUSDT/depth_snapshot?depth_levels=100")
        .expect("the KuCoin spot depth-seed feed parses")
}

fn spot_supplement() -> &'static dyn exi_venues::venue::supplement_seam::SupplementVenue {
    venue_registry::venue(v1::ExiVenue::Kucoin)
        .expect("KuCoin is registered")
        .supplement()
        .expect("KuCoin serves public REST supplements")
}

fn endpoints() -> exi_venues::VenueEndpoints {
    let origin = url::Url::parse("https://example.invalid").expect("the test origin parses");
    exi_venues::VenueEndpoints {
        spot_rest: origin.clone(),
        futures_rest: origin.clone(),
        spot_public_ws: origin.clone(),
        futures_public_ws: origin.clone(),
        spot_business_ws: origin.clone(),
        futures_business_ws: origin.clone(),
        spot_private_ws: origin.clone(),
        futures_private_ws: origin,
    }
}

fn query_value(url: &url::Url, key: &str) -> Option<String> {
    url.query_pairs()
        .find(|(name, _)| name == key)
        .map(|(_, value)| value.into_owned())
}

fn depth_snapshot(event: &v1::NormalizedMarketEvent) -> &v1::DepthSnapshotPayload {
    match event
        .payload
        .as_ref()
        .and_then(|payload| payload.payload.as_ref())
    {
        Some(v1::normalized_event_payload::Payload::DepthSnapshot(snapshot)) => snapshot,
        other => panic!("expected a depth snapshot, got {other:?}"),
    }
}

/// Rule: KuCoin's spot book seeds from UTA's credential-free full-depth
/// answer, one FULL read at weight 250 of the public pool, so the plan names
/// the UTA order-book route and its `tradeType`, `symbol` and `limit`.
/// Owner: the KuCoin public-supplement planner.
/// Interface: `SupplementVenue::plan` for
/// `feed://kucoin/spot/ETHUSDT/depth_snapshot?depth_levels=100`.
/// Inputs: the synthetic Spot catalog; KuCoin's published UTA order-book
/// parameters.
/// Must observe: `GET /api/ua/v2/market/orderbook` naming `SPOT`, the native
/// `ETH-USDT` symbol and `FULL`, charged at weight 250.
/// Proof limit: the request only; the answer is decoded by the case below and
/// no KuCoin request is made. KuCoin's page:
/// https://www.kucoin.com/docs-new/v2/rest/ua/get-orderbook
#[test]
fn kucoin_spot_full_depth_seed_plans_the_uta_full_book() {
    install_spot_catalog();
    let plan = spot_supplement()
        .plan(&endpoints(), spot_seed_feed(), 1, 1_700_000_400_000)
        .expect("the KuCoin spot depth-seed plan builds");
    assert_eq!(plan.url.path(), "/api/ua/v2/market/orderbook");
    assert_eq!(query_value(&plan.url, "tradeType").as_deref(), Some("SPOT"));
    assert_eq!(
        query_value(&plan.url, "symbol").as_deref(),
        Some("ETH-USDT")
    );
    assert_eq!(query_value(&plan.url, "limit").as_deref(), Some("FULL"));
    assert_eq!(
        plan.weight, 250,
        "one FULL read costs weight 250 of the public pool"
    );
}

/// Rule: the UTA full-depth answer decodes as the whole spot book, keeping
/// every row, stating its integer sequence, and carrying no venue time because
/// the answer states none.
/// Owner: the KuCoin supplement depth decoder.
/// Interface: `SupplementVenue::decode` after the synthetic Spot catalog
/// installs its wire symbols.
/// Inputs: `corpora/kucoin/deterministic/spot_uta_orderbook_full.json`, a
/// synthetic UTA answer with 120 bid and 110 ask `[price, size]` rows, no
/// per-row sequence and no time.
/// Must observe: one depth snapshot holding all 120 bids and 110 asks in the
/// venue's order, the integer `sequence` as both ends of the source sequence,
/// no source timestamp, and no zero-size level.
/// Proof limit: decoding of a synthetic answer; no KuCoin connection is opened
/// and the answer is not a capture. KuCoin's page:
/// https://www.kucoin.com/docs-new/v2/rest/ua/get-orderbook
#[test]
fn kucoin_spot_full_depth_seed_decodes_the_whole_book() {
    install_spot_catalog();
    let payload = deterministic_fixture("spot_uta_orderbook_full.json");
    let received = receive_timestamp();
    let frame = RawVenueFrame::new(
        v1::ExiVenue::Kucoin,
        v1::MarketType::Spot,
        1,
        &received,
        &payload,
    )
    .expect("the synthetic UTA full-depth frame satisfies the raw-frame contract");
    let events = spot_supplement()
        .decode(frame, None, &spot_seed_feed())
        .expect("the synthetic UTA full-depth answer decodes");
    let mut events = events
        .into_iter()
        .map(exi_venues::UnsequencedMarketEvent::into_contract)
        .collect::<Vec<_>>();
    assert_eq!(events.len(), 1, "the seed is one depth snapshot");
    let event = events.pop().expect("the depth snapshot was collected");
    let snapshot = depth_snapshot(&event);
    assert_eq!(snapshot.bid_levels.len(), 120, "no bid row is cut");
    assert_eq!(snapshot.ask_levels.len(), 110, "no ask row is cut");
    let bids = levels(&snapshot.bid_levels);
    assert_eq!(
        bids.first(),
        Some(&("2699.99".to_owned(), "2.5".to_owned())),
        "bids stay in the venue's high-to-low order"
    );
    assert_eq!(
        bids.last(),
        Some(&("2698.8".to_owned(), "17.375".to_owned())),
        "the deepest bid is the venue's, not a boundary"
    );
    let asks = levels(&snapshot.ask_levels);
    assert_eq!(
        asks.first(),
        Some(&("2700.55".to_owned(), "1.852509".to_owned())),
        "asks stay in the venue's low-to-high order"
    );
    assert_eq!(
        asks.last(),
        Some(&("2701.64".to_owned(), "10.027509".to_owned())),
        "the deepest ask is the venue's, not a boundary"
    );
    for level in snapshot.bid_levels.iter().chain(&snapshot.ask_levels) {
        let quantity = level
            .quantity
            .as_ref()
            .expect("a depth level states its quantity");
        assert!(
            !exi_venues::venue::is_zero_decimal(quantity),
            "the full book lists no zero-size level"
        );
    }
    assert_eq!(event.source_sequence_first, Some(23_311_897_523));
    assert_eq!(event.source_sequence_last, Some(23_311_897_523));
    assert!(
        event.source_timestamps.is_empty(),
        "the UTA answer states no time, so the event carries none"
    );
}

/// Rule: KuCoin's documented join procedure discards a depth delta whose
/// `sequenceEnd` is at or below the REST snapshot's sequence, on Spot and
/// Futures alike.
/// Owner: the KuCoin depth declaration read by EXI's books and depth relay.
/// Interface: `DECLARATION.market(..).depth`.
/// Inputs: KuCoin's spot and futures level 2 join procedures, which discard
/// the feed data at or below the snapshot sequence.
/// Must observe: both markets declare the instrument's continuous sequence and
/// the stale rule that drops a delta until the connection has applied its
/// first delta.
/// Proof limit: the declared rule only; the book's use of it is proven by the
/// book-source tests.
#[test]
fn kucoin_depth_discards_deltas_the_snapshot_includes() {
    for market in [v1::MarketType::Spot, v1::MarketType::Futures] {
        let market_declaration = venue_registry::kucoin::declaration::DECLARATION
            .market(market)
            .unwrap_or_else(|| panic!("KuCoin declares {market:?}"));
        assert_eq!(
            market_declaration.depth.continuity,
            DepthContinuity::InstrumentSequence,
            "KuCoin {market:?} depth keeps the book's own sequence"
        );
        assert!(
            market_declaration.depth.stale_delta == StaleDeltaRule::BeforeFirstDelta,
            "KuCoin {market:?} discards a delta the joined snapshot includes"
        );
    }
}
