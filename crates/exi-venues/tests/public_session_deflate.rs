//! permessage-deflate on the shared public-session driver, against a loopback
//! peer that frames and compresses on its own: raw deflate through flate2 with
//! a 15-bit window, a sync flush with its 4-byte tail removed, and RSV1 on a
//! message's first frame. Every retained frame of the five venues that accept
//! the extension must reach the driver byte for byte under each answer those
//! venues give, and the peer must read EXI's own messages under the context
//! rule the answer sets.

#![cfg_attr(not(feature = "corpora"), allow(dead_code, unused_imports))]

#[allow(dead_code)]
mod deflate_support;

use std::sync::Arc;
use std::time::Duration;

use deflate_support::{
    corpus_frames, deflate, frame, next_frame, start, Answer, Peer, BOTH_RESET, DECLINED, KEPT,
    KEPT_CLIENT_WINDOW, SERVER_RESET,
};
use exi_venues::venue::public_session::PublicSessionEvent;
use flate2::{Compress, Compression};

/// Sends every retained frame under `answer` and counts the frames that
/// arrive changed, after EXI's own messages arrived under the agreed context.
async fn changed_frames(frames: &Arc<Vec<Vec<u8>>>, answer: Answer) -> usize {
    let (listener, session, mut events) = start().await;
    let sent = Arc::clone(frames);
    let peer = tokio::spawn(async move {
        let mut peer = Peer::accept(&listener, answer).await;
        peer.read_subscriptions(answer).await;
        let mut compressor = Compress::new(Compression::default(), false);
        let mut out = Vec::new();
        for message in sent.iter() {
            out.clear();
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
            peer.write(&out).await;
        }
        peer
    });
    let mut changed = 0;
    tokio::time::timeout(Duration::from_secs(600), async {
        for sent in frames.iter() {
            if next_frame(&mut events).await != *sent {
                changed += 1;
            }
        }
    })
    .await
    .expect("every frame arrives within ten minutes");
    let _peer = peer.await.expect("the peer sends every frame");
    session.abort();
    changed
}

/// Every retained frame of the five venues arrives unchanged under each of
/// their answers, and under a refusal of the offer.
#[cfg(feature = "corpora")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_retained_frame_survives_every_answer() {
    let frames = Arc::new(corpus_frames());
    for answer in [KEPT, KEPT_CLIENT_WINDOW, SERVER_RESET, BOTH_RESET, DECLINED] {
        let changed = changed_frames(&frames, answer).await;
        assert_eq!(
            changed,
            0,
            "{changed} of {} frames changed under {:?}",
            frames.len(),
            answer.extension
        );
    }
}

/// A compressed message in three frames, RSV1 on the first only, with a ping
/// between the first and second, arrives whole, and the ping is answered with
/// its payload.
#[cfg(feature = "corpora")]
#[tokio::test]
async fn a_fragmented_compressed_message_arrives_whole_around_a_ping() {
    let message = corpus_frames()
        .into_iter()
        .max_by_key(Vec::len)
        .expect("a retained frame");
    let (listener, session, mut events) = start().await;
    let sent = message.clone();
    let peer = tokio::spawn(async move {
        let mut peer = Peer::accept(&listener, KEPT).await;
        peer.read_subscriptions(KEPT).await;
        let compressed = deflate(
            &mut Compress::new(Compression::default(), false),
            &sent,
            true,
        );
        let third = compressed.len() / 3;
        let (first, rest) = compressed.split_at(third);
        let (second, last) = rest.split_at(third);
        let mut out = Vec::new();
        frame(false, true, 1, first, &mut out);
        frame(true, false, 9, b"between fragments", &mut out);
        frame(false, false, 0, second, &mut out);
        frame(true, false, 0, last, &mut out);
        peer.write(&out).await;
        let pong = peer.read_frame().await;
        assert_eq!(
            (pong.opcode, pong.rsv1, pong.payload.as_slice()),
            (10, false, b"between fragments".as_slice()),
            "EXI answers the ping with its payload and never compresses a control frame"
        );
        peer
    });
    let received = tokio::time::timeout(Duration::from_secs(30), next_frame(&mut events))
        .await
        .expect("the message arrives");
    let _peer = peer.await.expect("the peer reads the pong");
    session.abort();
    assert!(
        received == message,
        "the fragmented message changed: {} bytes became {}",
        message.len(),
        received.len()
    );
}

/// An answer the library cannot honour fails the connection, and the session
/// reports the failure instead of connecting.
#[tokio::test]
async fn an_eight_bit_client_window_fails_the_connection() {
    const EIGHT_BITS: Answer = Answer {
        extension: Some("permessage-deflate; client_max_window_bits=8"),
        server_context_kept: true,
        client_context_kept: true,
    };
    let (listener, session, mut events) = start().await;
    let peer = tokio::spawn(async move { Peer::accept(&listener, EIGHT_BITS).await });
    let event = tokio::time::timeout(Duration::from_secs(30), events.recv())
        .await
        .expect("the session reports")
        .expect("the session reports");
    let _peer = peer.await.expect("the peer answers");
    session.abort();
    match event {
        PublicSessionEvent::ConnectionEnded { detail, .. } => assert!(
            detail
                .to_ascii_lowercase()
                .contains("sec-websocket-extensions"),
            "the failure names the refused extension answer: {detail}"
        ),
        PublicSessionEvent::Connected { .. } => {
            panic!("EXI connected under an answer it cannot honour")
        }
        _ => panic!("the session reported something other than the failed connection"),
    }
}
