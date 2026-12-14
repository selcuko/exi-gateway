//! Compare the binary's input counters with this suite's retained-input decode.

use crate::binary::{launch, samples, JUDGE_DEADLINE};
use crate::evidence::Corpus;
use exi_contract::v1;
use futures_util::StreamExt;
use serde_json::{json, Value};
use std::collections::BTreeMap;
use std::error::Error;
use std::path::PathBuf;
use std::time::{Duration, Instant};

type Counts = BTreeMap<(String, String), u64>;

async fn counts(
    client: &reqwest::Client,
    endpoint: &str,
    market: v1::MarketType,
) -> Result<Counts, Box<dyn Error>> {
    let text = client
        .get(endpoint)
        .send()
        .await?
        .error_for_status()?
        .text()
        .await?;
    let mut counts = Counts::new();
    for sample in samples(&text, "exi_venue_inputs_total") {
        let (labels, value) = sample?;
        if labels.get("surface") != Some(&"public") {
            continue;
        }
        let market = match market {
            v1::MarketType::Spot => "spot",
            v1::MarketType::Futures => "futures",
            v1::MarketType::Unspecified => unreachable!("capture has a market"),
        };
        if labels.len() != 5 || labels["venue"] != "bybit" || labels["market"] != market {
            return Err(format!("wrong evidence labels: {labels:?}").into());
        }
        counts.insert(
            (labels["item"].to_owned(), labels["outcome"].to_owned()),
            value as u64,
        );
    }
    Ok(counts)
}

fn delta(before: &Counts, after: &Counts) -> Counts {
    after
        .iter()
        .map(|(cell, value)| (cell.clone(), value - before.get(cell).copied().unwrap_or(0)))
        .collect()
}

pub(crate) async fn run(exi: &PathBuf, corpus: &Corpus) -> Result<String, Box<dyn Error>> {
    let replay = crate::replay::replay(corpus)?;
    let mut expected = Counts::new();
    for frame in &replay.recorded.frames {
        for event in frame
            .result
            .as_ref()
            .map_err(|error| format!("retained frame: {error}"))?
        {
            let family =
                v1::EventFamily::try_from(event.feed_key.as_ref().expect("decoded feed").family)?;
            let item = family
                .as_str_name()
                .strip_prefix("EVENT_FAMILY_")
                .expect("family prefix")
                .to_ascii_lowercase();
            *expected
                .entry((item.clone(), "decoded".to_owned()))
                .or_default() += 1;
            for outcome in ["refused", "failed", "cancelled"] {
                expected
                    .entry((item.clone(), outcome.to_owned()))
                    .or_default();
            }
        }
    }
    let bad_index = corpus
        .frames
        .iter()
        .position(|frame| {
            serde_json::from_slice::<Value>(&frame.payload).is_ok_and(|value| {
                value["topic"]
                    .as_str()
                    .is_some_and(|topic| topic.starts_with("publicTrade."))
            })
        })
        .ok_or("capture has no trade for the refused-frame control")?;
    let (mut supervised, _, channel) = launch(exi, corpus, "evidence", true, None).await?;
    let mut market = v1::market_data_service_client::MarketDataServiceClient::new(channel);
    let mut stream = market
        .stream_market_data(v1::MarketStreamRequest {
            consumer: "exi-suite-input-counter".to_owned(),
            demand_class: v1::DemandClass::Ordinary as i32,
            feeds: replay
                .demand
                .into_iter()
                .map(|feed| v1::FeedDemand {
                    feed_key: Some(feed),
                    conflatable: false,
                    refresh_interval: None,
                    open_span_candle: false,
                })
                .collect(),
        })
        .await?
        .into_inner();
    supervised.servers.push(tokio::spawn(async move {
        while stream.next().await.is_some() {}
    }));
    let client = reqwest::Client::new();
    let deadline = Instant::now() + JUDGE_DEADLINE;
    loop {
        let response = client
            .get(format!("{}/__replay/state", supervised.venue_endpoint))
            .send()
            .await?
            .text()
            .await?;
        if serde_json::from_str::<Value>(&response)?["connections"].as_u64() == Some(1) {
            break;
        }
        if Instant::now() >= deadline {
            return Err("counter replay never subscribed".into());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let before = counts(&client, &supervised.metrics_endpoint, corpus.market).await?;
    client.post(format!("{}/__replay", supervised.venue_endpoint))
        .body(json!({"action":"frames", "indices":(0..corpus.frames.len()).collect::<Vec<_>>(), "delay_ms":0}).to_string())
        .send().await?.error_for_status()?;
    // Drain the consumer concurrently with scrapes, so delivery cannot hold up input.
    let after = loop {
        let after = counts(&client, &supervised.metrics_endpoint, corpus.market).await?;
        if delta(&before, &after) == expected {
            break after;
        }
        if Instant::now() >= deadline {
            return Err(format!(
                "counter delta {:?}, suite decoded {expected:?}",
                delta(&before, &after)
            )
            .into());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    client
        .post(format!("{}/__replay", supervised.venue_endpoint))
        .body(json!({"action":"corrupt_price", "index":bad_index}).to_string())
        .send()
        .await?
        .error_for_status()?;
    loop {
        let observed = counts(&client, &supervised.metrics_endpoint, corpus.market).await?;
        let changes = delta(&after, &observed);
        if changes.get(&("trade".to_owned(), "refused".to_owned())) == Some(&1) {
            if changes.iter().any(|((item, outcome), count)| {
                *count != 0 && (item != "trade" || outcome != "refused")
            }) {
                return Err(format!("bad frame changed other counts: {changes:?}").into());
            }
            break;
        }
        if Instant::now() >= deadline {
            return Err("bad frame did not increase refused by one".into());
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    supervised.failed = false;
    Ok(format!(
        "{} evidence counter: per-cell decoded deltas {expected:?}; bad trade refused +1\n",
        corpus.name()
    ))
}
