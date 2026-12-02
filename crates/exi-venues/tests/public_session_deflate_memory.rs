//! What a negotiated permessage-deflate connection costs in resident memory.
//! One process opens 40 public sessions that the loopback peer declines, then
//! 40 that it accepts with Binance's answer, and reads its resident set
//! before and after each batch. This file holds one case, so its test
//! binary runs nothing else meanwhile.

#![cfg_attr(not(feature = "corpora"), allow(dead_code, unused_imports))]

// This case uses only part of the shared peer.
#[allow(dead_code)]
mod deflate_support;

use std::sync::Arc;
use std::time::Duration;

use deflate_support::{
    capture_frames, corpora, deflate, frame, next_frame, spawn_session, Answer, Peer, DECLINED,
    SERVER_RESET,
};
use flate2::{Compress, Compression};
use tokio::net::TcpListener;

// 40 declined + 40 negotiated sessions hold 160 loopback sockets at once,
// staying below macOS's default 256 file-descriptor soft limit while keeping
// the per-connection bound (20 MB total) well above page granularity.
const CONNECTIONS: usize = 40;
/// The venue frames each connection reads, so its inflater has used its
/// window.
const FRAMES: usize = 20;
/// The most compression may add to one connection: 0.5 MB beyond what a
/// declined connection holds.
const BOUND_BYTES: u64 = 500_000;

/// The process's resident set: `VmRSS` on Linux, `ps` elsewhere.
fn resident_bytes() -> u64 {
    if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
        let line = status
            .lines()
            .find(|line| line.starts_with("VmRSS:"))
            .expect("the status names the resident set");
        let kib: u64 = line
            .split_whitespace()
            .nth(1)
            .and_then(|value| value.parse().ok())
            .expect("the resident set is a number of KiB");
        return kib * 1024;
    }
    let output = std::process::Command::new("ps")
        .args(["-o", "rss=", "-p", &std::process::id().to_string()])
        .output()
        .expect("ps reports the resident set");
    let kib: u64 = String::from_utf8_lossy(&output.stdout)
        .trim()
        .parse()
        .expect("ps reports KiB");
    kib * 1024
}

/// Opens `CONNECTIONS` sessions whose peer answers with `answer` and sends
/// each one `frames`, and returns both ends once every session has read them.
async fn open(
    frames: &Arc<Vec<Vec<u8>>>,
    answer: Answer,
) -> (Vec<tokio::task::JoinHandle<()>>, Vec<Peer>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener binds");
    let url = format!("ws://{}", listener.local_addr().expect("loopback address"));
    let sent = Arc::clone(frames);
    let peers = tokio::spawn(async move {
        let mut compressor = Compress::new(Compression::default(), false);
        let mut peers = Vec::with_capacity(CONNECTIONS);
        for _ in 0..CONNECTIONS {
            let mut peer = Peer::accept(&listener, answer).await;
            peer.read_subscriptions(answer).await;
            let mut out = Vec::new();
            for message in sent.iter() {
                match answer.extension {
                    Some(_) => frame(
                        true,
                        true,
                        1,
                        &deflate(&mut compressor, message, answer.server_context_kept),
                        &mut out,
                    ),
                    None => frame(true, false, 1, message, &mut out),
                }
            }
            peer.write(&out).await;
            peers.push(peer);
        }
        peers
    });
    let mut sessions = Vec::with_capacity(CONNECTIONS);
    for _ in 0..CONNECTIONS {
        let (session, mut events) = spawn_session(url.clone());
        tokio::time::timeout(Duration::from_secs(30), async {
            for sent in frames.iter() {
                assert!(next_frame(&mut events).await == *sent, "a frame changed");
            }
        })
        .await
        .expect("each session reads its frames");
        sessions.push(session);
    }
    let peers = peers.await.expect("the peer serves every connection");
    (sessions, peers)
}

#[cfg(feature = "corpora")]
#[tokio::test]
async fn compression_costs_a_connection_at_most_half_a_megabyte() {
    // Only the first frames are sent; the capture stays allocated, so no freed
    // memory is reused while the resident set is read.
    let capture = capture_frames(&corpora().join("bybit/spot-20261008/frames.bin"));
    let frames = Arc::new(capture[..FRAMES].to_vec());
    let before = resident_bytes();
    let (_plain_sessions, _plain_peers) = open(&frames, DECLINED).await;
    let plain = resident_bytes();
    let (_sessions, _peers) = open(&frames, SERVER_RESET).await;
    let negotiated = resident_bytes();
    let per_plain = plain.saturating_sub(before) / CONNECTIONS as u64;
    let per_negotiated = negotiated.saturating_sub(plain) / CONNECTIONS as u64;
    let compression = per_negotiated.saturating_sub(per_plain);
    eprintln!(
        "resident bytes per connection: {per_plain} declined, {per_negotiated} negotiated, \
         {compression} for compression"
    );
    assert!(
        compression <= BOUND_BYTES,
        "compression added {compression} resident bytes to a connection, above {BOUND_BYTES}"
    );
    drop(capture);
}
