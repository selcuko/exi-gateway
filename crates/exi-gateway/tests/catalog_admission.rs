//! Catalog admission uses retained venue identities and the discovery hand-off.
#![cfg(feature = "corpora")]
use exi_contract::{catalog_scope_state, format_instrument_id, v1};
use exi_gateway::demand::DemandManager;
use exi_gateway::{catalog_demand_channel, CatalogRegistry, ExiConfig};

fn observed_at() -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: 1,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::Receive as i32,
    }
}

fn trade(venue: v1::ExiVenue, market: v1::MarketType, symbol: &str) -> v1::FeedDemand {
    v1::FeedDemand {
        feed_key: Some(v1::FeedKey {
            instrument: Some(v1::InstrumentIdentity {
                instrument_id: format_instrument_id(venue, market, symbol),
                venue: venue as i32,
                market_type: market as i32,
                venue_symbol: symbol.to_owned(),
            }),
            family: v1::EventFamily::Trade as i32,
            parameters: Some(v1::FeedParameters::default()),
        }),
        conflatable: false,
        refresh_interval: None,
        open_span_candle: false,
    }
}

#[tokio::test]
async fn stale_catalog_miss_is_admitted_after_the_scoped_refresh() {
    let catalog = CatalogRegistry::new(&ExiConfig::public().unwrap()).unwrap();
    let scope = v1::CatalogScope {
        venue: v1::ExiVenue::Bybit as i32,
        market_type: v1::MarketType::Futures as i32,
    };
    let fresh = catalog
        .decode_and_publish(
            scope.clone(),
            &exi_test::corpora::read("bybit/linear-catalog-20261022/catalog.body"),
            observed_at(),
        )
        .unwrap();
    assert!(fresh
        .instruments
        .iter()
        .any(|row| row.instrument.as_ref().unwrap().venue_symbol == "BTCUSDT"));
    let mut stale = fresh.clone();
    stale
        .instruments
        .retain(|row| row.instrument.as_ref().unwrap().venue_symbol != "BTCUSDT");
    stale.state = catalog_scope_state(&stale.instruments, &stale.rejections) as i32;
    catalog.publish(stale).unwrap();
    let demand = DemandManager::new([v1::ExiVenue::Bybit]);
    let (refresh, mut worker) = catalog_demand_channel();
    let feeds = [trade(
        v1::ExiVenue::Bybit,
        v1::MarketType::Futures,
        "BTCUSDT",
    )];
    let ((), admission) = tokio::join!(
        biased;
        async {
            let (requested, completed) = worker.recv().await.unwrap();
            assert_eq!(requested, scope);
            catalog.publish(fresh).unwrap();
            completed.unwrap().send(true).unwrap();
        },
        demand.admit_stream(&feeds, &catalog, Some(&refresh)),
    );
    assert_eq!(
        admission.unwrap().results[0].disposition,
        v1::FeedAdmissionDisposition::Admitted as i32
    );
}

#[tokio::test]
async fn kraken_native_xbt_metadata_rejection_keeps_the_canonical_feed_admitted() {
    let catalog = CatalogRegistry::new(&ExiConfig::public().unwrap()).unwrap();
    let mut raw: serde_json::Value =
        serde_json::from_slice(&exi_test::corpora::read("kraken/spot/catalogs/000.body")).unwrap();
    assert_eq!(raw["result"]["XXBTZUSD"]["wsname"], "XBT/USD");
    // A missing lot rule rejects metadata, not the venue's listed identity.
    raw["result"]["XXBTZUSD"]["lot_decimals"] = serde_json::Value::Null;
    let snapshot = catalog
        .decode_and_publish(
            v1::CatalogScope {
                venue: v1::ExiVenue::Kraken as i32,
                market_type: v1::MarketType::Spot as i32,
            },
            &serde_json::to_vec(&raw).unwrap(),
            observed_at(),
        )
        .unwrap();
    assert!(snapshot
        .rejections
        .iter()
        .any(|row| row.venue_symbol.as_deref() == Some("BTCUSD")));
    let demand = DemandManager::new([v1::ExiVenue::Kraken]);
    let (refresh, mut worker) = catalog_demand_channel();
    let feeds = [trade(v1::ExiVenue::Kraken, v1::MarketType::Spot, "BTCUSD")];
    tokio::select! {
        admission = demand.admit_stream(&feeds, &catalog, Some(&refresh)) => {
            assert_eq!(admission.unwrap().results[0].disposition, v1::FeedAdmissionDisposition::Admitted as i32);
        }
        request = worker.recv() => panic!("known Kraken symbol requested a refresh: {:?}", request.map(|(scope, _)| scope)),
    }
}
