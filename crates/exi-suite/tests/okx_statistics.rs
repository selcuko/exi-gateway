#![cfg(feature = "corpora")]

use exi_contract::{parse_feed_id, v1};
use exi_venues::venue::RawVenueFrame;
use exi_venues::venue_registry;
use exi_venues::VenueEndpoints;
use url::Url;

const PERIOD_MS: i64 = 5 * 60 * 1_000;
const FINALITY_MARGIN_MS: i64 = 10 * 60 * 1_000;
const FIRST_RECORDED_PERIOD_MS: i64 = 1_792_701_600_000;

#[derive(Clone, Copy)]
struct StatisticRow {
    period_start_ms: i64,
    sell_volume: &'static str,
    buy_volume: &'static str,
}

const RECORDED_ROWS: [StatisticRow; 3] = [
    StatisticRow {
        period_start_ms: FIRST_RECORDED_PERIOD_MS,
        sell_volume: "6761.23",
        buy_volume: "15559.42",
    },
    StatisticRow {
        period_start_ms: FIRST_RECORDED_PERIOD_MS + PERIOD_MS,
        sell_volume: "10866.15",
        buy_volume: "5607.96",
    },
    StatisticRow {
        period_start_ms: FIRST_RECORDED_PERIOD_MS + 2 * PERIOD_MS,
        sell_volume: "2680.03",
        buy_volume: "7468.85",
    },
];

// Derived continuation of the issue's retained rows for the later polls.
const DERIVED_ROWS: [StatisticRow; 5] = [
    StatisticRow {
        period_start_ms: FIRST_RECORDED_PERIOD_MS + 3 * PERIOD_MS,
        sell_volume: "101.25",
        buy_volume: "202.50",
    },
    StatisticRow {
        period_start_ms: FIRST_RECORDED_PERIOD_MS + 4 * PERIOD_MS,
        sell_volume: "102.25",
        buy_volume: "204.50",
    },
    StatisticRow {
        period_start_ms: FIRST_RECORDED_PERIOD_MS + 5 * PERIOD_MS,
        sell_volume: "103.25",
        buy_volume: "206.50",
    },
    StatisticRow {
        period_start_ms: FIRST_RECORDED_PERIOD_MS + 6 * PERIOD_MS,
        sell_volume: "104.25",
        buy_volume: "208.50",
    },
    StatisticRow {
        period_start_ms: FIRST_RECORDED_PERIOD_MS + 7 * PERIOD_MS,
        sell_volume: "105.25",
        buy_volume: "210.50",
    },
];

fn endpoints() -> VenueEndpoints {
    let base = Url::parse("https://example.invalid").expect("test endpoint must parse");
    VenueEndpoints {
        spot_rest: base.clone(),
        futures_rest: base.clone(),
        spot_public_ws: base.clone(),
        futures_public_ws: base.clone(),
        spot_business_ws: base.clone(),
        futures_business_ws: base.clone(),
        spot_private_ws: base.clone(),
        futures_private_ws: base,
    }
}

fn answer_at(receive_ms: i64, limit: usize) -> Vec<u8> {
    answer_from_rows(
        receive_ms,
        limit,
        RECORDED_ROWS.iter().chain(DERIVED_ROWS.iter()).collect(),
        true,
    )
}

fn ascending_derived_answer_at(receive_ms: i64, limit: usize) -> Vec<u8> {
    answer_from_rows(receive_ms, limit, DERIVED_ROWS.iter().collect(), false)
}

fn answer_from_rows(
    receive_ms: i64,
    limit: usize,
    mut rows: Vec<&StatisticRow>,
    newest_first: bool,
) -> Vec<u8> {
    let latest_period_start = receive_ms.div_euclid(PERIOD_MS) * PERIOD_MS;
    rows.retain(|row| row.period_start_ms <= latest_period_start);
    if newest_first {
        rows.reverse();
    }
    let data = rows
        .into_iter()
        .take(limit)
        .map(|row| {
            format!(
                r#"["{}","{}","{}"]"#,
                row.period_start_ms, row.sell_volume, row.buy_volume
            )
        })
        .collect::<Vec<_>>()
        .join(",");
    format!(r#"{{"code":"0","data":[{data}],"msg":""}}"#).into_bytes()
}

#[test]
fn okx_taker_volume_waits_for_the_finality_margin() {
    venue_registry::okx::decode_catalog(
        v1::MarketType::Futures,
        &exi_test::corpora::read("okx/futures-20261008/catalogs/000.body"),
        v1::Timestamp {
            epoch_value: 1_791_434_672_138,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Receive as i32,
        },
    )
    .expect("retained OKX catalog must load before planning statistics");
    let feed = parse_feed_id("feed://okx/futures/SOLUSDT/taker_volume?interval=5m")
        .expect("OKX taker-volume feed must parse");
    let supplement = venue_registry::venue(v1::ExiVenue::Okx)
        .expect("OKX venue must be registered")
        .supplement()
        .expect("OKX statistics supplement must be registered");
    let plan = supplement
        .plan(&endpoints(), feed.clone(), 1, 1_791_434_672_138)
        .expect("OKX taker-volume plan must build");
    assert_eq!(
        plan.url
            .query_pairs()
            .find(|(key, _)| key == "limit")
            .map(|(_, value)| value.into_owned())
            .as_deref(),
        Some("5"),
        "the 5m request includes an open row, the margin window, and two periods across one missed poll"
    );

    let poll_answer = |receive_ms: i64,
                       answer: Vec<u8>,
                       last_delivered_period_ms: &mut Option<i64>,
                       published_periods: &mut Vec<i64>| {
        let receive = v1::Timestamp {
            epoch_value: receive_ms,
            unit: v1::TimeUnit::Milliseconds as i32,
            kind: v1::TimestampKind::Receive as i32,
        };
        let frame = RawVenueFrame::new(
            v1::ExiVenue::Okx,
            v1::MarketType::Futures,
            1,
            &receive,
            &answer,
        )
        .expect("OKX response frame must be valid");
        let events = supplement
            .decode(frame, None, &feed)
            .expect("OKX taker-volume answer must decode");
        for event in &events {
            let period_start_ms = venue_registry::okx::taker_volume_period_ms(event);
            assert!(
                period_start_ms + PERIOD_MS <= receive_ms,
                "an unfinished period must not be published"
            );
            assert!(
                period_start_ms + PERIOD_MS + FINALITY_MARGIN_MS <= receive_ms,
                "a period inside the finality margin must not be published"
            );
        }
        for event in venue_registry::okx::taker_volume_rows_after(events, *last_delivered_period_ms)
        {
            let period_start_ms = venue_registry::okx::taker_volume_period_ms(&event);
            published_periods.push(period_start_ms);
            *last_delivered_period_ms = Some(period_start_ms);
        }
    };
    let poll = |receive_ms: i64,
                last_delivered_period_ms: &mut Option<i64>,
                published_periods: &mut Vec<i64>| {
        poll_answer(
            receive_ms,
            answer_at(receive_ms, 5),
            last_delivered_period_ms,
            published_periods,
        );
    };

    let base = FIRST_RECORDED_PERIOD_MS;
    let recorded_receive_ms = 1_792_702_721_000;

    let mut regular_last = None;
    let mut regular_published = Vec::new();
    poll(
        recorded_receive_ms,
        &mut regular_last,
        &mut regular_published,
    );
    poll(
        recorded_receive_ms + PERIOD_MS,
        &mut regular_last,
        &mut regular_published,
    );
    poll(
        recorded_receive_ms + 2 * PERIOD_MS,
        &mut regular_last,
        &mut regular_published,
    );
    assert_eq!(
        regular_published,
        vec![base, base + PERIOD_MS, base + 2 * PERIOD_MS],
        "regular polls publish each final period in order"
    );

    // The 20:59:59 and 21:05:01 receipts would skip 20:45 if only the newest
    // eligible row were published.
    let mut skipped_last = None;
    let mut skipped_published = Vec::new();
    poll(
        base + 4 * PERIOD_MS - 1,
        &mut skipped_last,
        &mut skipped_published,
    );
    poll(
        base + 5 * PERIOD_MS + 1,
        &mut skipped_last,
        &mut skipped_published,
    );
    assert_eq!(
        skipped_published,
        vec![base, base + PERIOD_MS, base + 2 * PERIOD_MS],
        "the irregular pair publishes every eligible period in order"
    );

    // The 21:00:01 and 21:04:59 receipts leave 20:45 eligible twice.
    let mut repeated_last = None;
    let mut repeated_published = Vec::new();
    poll(
        base + 4 * PERIOD_MS - 1,
        &mut repeated_last,
        &mut repeated_published,
    );
    poll(
        base + 4 * PERIOD_MS + 1,
        &mut repeated_last,
        &mut repeated_published,
    );
    poll(
        base + 5 * PERIOD_MS - 1,
        &mut repeated_last,
        &mut repeated_published,
    );
    assert_eq!(
        repeated_published,
        vec![base, base + PERIOD_MS],
        "the repeated eligible period is published once"
    );

    let mut failed_last = None;
    let mut failed_published = Vec::new();
    poll(
        base + 4 * PERIOD_MS - 1,
        &mut failed_last,
        &mut failed_published,
    );
    // No answer at the next 5m poll: it failed. The following good poll is
    // two periods after the previous success.
    poll(
        base + 6 * PERIOD_MS - 1,
        &mut failed_last,
        &mut failed_published,
    );
    assert_eq!(
        failed_published,
        vec![base, base + PERIOD_MS, base + 2 * PERIOD_MS],
        "the first good poll after a failure catches up both eligible periods"
    );

    // Derived rows stand in for an ascending answer from OKX.
    let mut ascending_last = None;
    let mut ascending_published = Vec::new();
    let ascending_receive_ms = base + 10 * PERIOD_MS;
    poll_answer(
        ascending_receive_ms,
        ascending_derived_answer_at(ascending_receive_ms, 5),
        &mut ascending_last,
        &mut ascending_published,
    );
    poll_answer(
        ascending_receive_ms + PERIOD_MS,
        ascending_derived_answer_at(ascending_receive_ms + PERIOD_MS, 5),
        &mut ascending_last,
        &mut ascending_published,
    );
    assert_eq!(
        ascending_published,
        vec![
            base + 3 * PERIOD_MS,
            base + 4 * PERIOD_MS,
            base + 5 * PERIOD_MS,
            base + 6 * PERIOD_MS,
            base + 7 * PERIOD_MS,
        ],
        "ascending derived rows publish oldest first and only once"
    );
}
