//! SDK calls against the same unmodified binary and loopback venue as replay.

use crate::binary::launch;
use crate::evidence::{self, CorpusKind};
use base64::Engine;
use exi_contract::v1;
use prost::Message;
use serde_json::{json, Value};
use std::error::Error;
use std::path::PathBuf;
use std::process::Command;

/// How long one stream item may take. This is a hang detector, not a timing
/// requirement: a loaded host has run the tier four to five times slower than
/// its peers, so the binary tier's stage bound leaves too little room.
const ITEM_DEADLINE_SECONDS: u64 = 180;

pub fn run(exi: PathBuf, root: PathBuf) -> Result<bool, Box<dyn Error>> {
    let directories = if root.join("manifest.toml").is_file() {
        vec![root]
    } else {
        let (directories, structural) = evidence::discover(&root)?;
        if !structural.is_empty() {
            return Err(structural.join("; ").into());
        }
        directories
    };
    // Bybit's retained 50-level stream supplies snapshots, deltas, and exact
    // update ids. The other venues still run through the Rust replay client.
    let mut selected = None;
    for directory in directories {
        let corpus = evidence::read(&directory)?;
        if corpus.venue == v1::ExiVenue::Bybit
            && corpus.market == v1::MarketType::Futures
            && matches!(corpus.kind, CorpusKind::Versioned | CorpusKind::VersionedV2)
        {
            selected = Some(corpus);
            break;
        }
    }
    let Some(corpus) = selected else {
        println!("SDK integration: not judged; selection has no retained Bybit futures catalog and depth capture");
        return Ok(false);
    };
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        let (mut predecessor, _, _) = launch(&exi, &corpus, "SDK predecessor", true, None).await?;
        let (mut successor, _, _) = launch(
            &exi,
            &corpus,
            "SDK successor",
            true,
            Some(&predecessor.endpoint),
        )
        .await?;
        let feeds: Vec<String> = crate::replay::capture_demand(&corpus)
            .iter()
            .map(|feed| base64::engine::general_purpose::STANDARD.encode(feed.encode_to_vec()))
            .collect();
        let reader = crate::facts::for_venue(corpus.venue)
            .ok_or("SDK subject has no independent frame reader")?;
        let mut frames = Vec::new();
        for (index, frame) in corpus.frames.iter().enumerate() {
            let payload: Value = serde_json::from_slice(&frame.payload)?;
            let facts = reader.frame(corpus.market, &payload)?;
            if facts.families.iter().any(|family| {
                matches!(
                    family,
                    v1::EventFamily::DepthSnapshot
                        | v1::EventFamily::DepthDelta
                        | v1::EventFamily::Trade
                )
            }) {
                frames.push(json!({"index": index, "payload": payload}));
            }
        }
        let catalogs: Vec<Value> = corpus
            .catalogs
            .iter()
            .map(|body| serde_json::from_slice(body))
            .collect::<Result<_, _>>()?;
        let context = predecessor.root.join("sdk-input.json");
        std::fs::write(
            &context,
            json!({
                "target": predecessor.endpoint.trim_start_matches("http://"),
                "venue": predecessor.venue_endpoint,
                "successor_target": successor.endpoint.trim_start_matches("http://"),
                "successor_venue": successor.venue_endpoint,
                "successor_log": successor.root.join("exi.log"),
                "observation_seconds": ITEM_DEADLINE_SECONDS,
                "feeds": feeds,
                "frames": frames,
                "catalogs": catalogs,
            })
            .to_string(),
        )?;
        // Callers run from the Cargo workspace, one directory below the repository root.
        let repository = std::env::current_dir()?.join("..");
        let mut command = Command::new("uv");
        command
            .current_dir(repository)
            .args([
                "run",
                "--locked",
                "--managed-python",
                "--extra",
                "exi",
                "python",
                "crates/exi-suite/python/test_surface.py",
            ])
            .env("EXI_SUITE_INPUT", context);
        let result = command.status()?;
        predecessor.failed = !result.success();
        successor.failed = !result.success();
        Ok(!result.success())
    })
}
