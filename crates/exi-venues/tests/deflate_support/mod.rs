//! The loopback peer and venue the permessage-deflate cases share. The peer
//! frames and compresses on its own: raw deflate through flate2 with a 15-bit
//! window, a sync flush with its 4-byte tail removed, and RSV1 on a message's
//! first frame.

use std::collections::VecDeque;
use std::path::{Path, PathBuf};

use exi_venues::venue::public_session::{
    run_session, Control, PendingRequest, PublicSessionEvent, Request, SessionTarget, SessionVenue,
};
use exi_venues::venue::ReconnectPolicy;
use flate2::{Compress, Decompress, FlushCompress, FlushDecompress};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::handshake::derive_accept_key;

/// The offer the library sends; the peer refuses any other.
pub const OFFER: &str = "permessage-deflate; client_max_window_bits";
/// The empty stored block a sync flush ends with, which RFC 7692 strips.
pub const TAIL: [u8; 4] = [0x00, 0x00, 0xff, 0xff];
/// The venues whose public servers accept the offer.
pub const VENUES: [&str; 5] = ["binance", "bybit", "coinbase", "kucoin", "okx"];
/// EXI's own messages on a connection: three subscriptions that share most of
/// their bytes, so a kept compression context refers back to earlier ones.
pub const SUBSCRIPTIONS: [&str; 3] = [
    r#"{"op":"subscribe","args":["publicTrade.ETHUSDT","orderbook.50.ETHUSDT"],"req_id":"1"}"#,
    r#"{"op":"subscribe","args":["publicTrade.BTCUSDT","orderbook.50.BTCUSDT"],"req_id":"2"}"#,
    r#"{"op":"subscribe","args":["publicTrade.SOLUSDT","orderbook.50.SOLUSDT"],"req_id":"3"}"#,
];

/// One answer to the offer and the compression contexts it sets.
#[derive(Clone, Copy)]
pub struct Answer {
    pub extension: Option<&'static str>,
    /// The peer keeps its compression context across messages.
    pub server_context_kept: bool,
    /// EXI keeps its compression context across its own messages.
    pub client_context_kept: bool,
}

/// KuCoin's and OKX's answer.
pub const KEPT: Answer = Answer {
    extension: Some("permessage-deflate"),
    server_context_kept: true,
    client_context_kept: true,
};
/// Coinbase futures' answer.
pub const KEPT_CLIENT_WINDOW: Answer = Answer {
    extension: Some("permessage-deflate; client_max_window_bits=15"),
    server_context_kept: true,
    client_context_kept: true,
};
/// Binance's answer.
pub const SERVER_RESET: Answer = Answer {
    extension: Some("permessage-deflate; server_no_context_takeover; client_max_window_bits=15"),
    server_context_kept: false,
    client_context_kept: true,
};
/// Bybit's and Coinbase spot's answer.
pub const BOTH_RESET: Answer = Answer {
    extension: Some("permessage-deflate; server_no_context_takeover; client_no_context_takeover"),
    server_context_kept: false,
    client_context_kept: false,
};
/// Gate's, Kraken's and MEXC's answer.
pub const DECLINED: Answer = Answer {
    extension: None,
    server_context_kept: false,
    client_context_kept: false,
};

pub struct LoopbackVenue {
    pub url: String,
}

impl SessionVenue for LoopbackVenue {
    const NAME: &'static str = "Loopback";

    type Command = ();
    type RequestKey = ();
    type Error = std::io::Error;

    fn first_connection_epoch(&self) -> u64 {
        1
    }

    fn reconnect_policy(&self) -> ReconnectPolicy {
        ReconnectPolicy::new(60_000, 60_000).expect("loopback reconnect policy must be valid")
    }

    async fn connection_target(
        &mut self,
        _connection_epoch: u64,
    ) -> Result<SessionTarget<Self>, Self::Error> {
        Ok(SessionTarget {
            url: self.url.clone(),
            deflate: true,
            headers: &[],
            heartbeat: None,
            read_idle_timeout: None,
            lifetime: None,
        })
    }

    fn awaits_acknowledgement(_key: &()) -> bool {
        false
    }

    fn open_connection(&mut self, requests: &mut Vec<Request<()>>) -> Result<(), Self::Error> {
        requests.extend(SUBSCRIPTIONS.iter().map(|text| Request {
            text: (*text).to_owned(),
            key: (),
            topics: Vec::new(),
            subscribe: true,
        }));
        Ok(())
    }

    fn command(
        &mut self,
        _command: (),
        _queued: &mut mpsc::Receiver<()>,
        _requests: &mut Vec<Request<()>>,
    ) -> Result<Option<String>, Self::Error> {
        Ok(None)
    }

    fn classify(
        &mut self,
        _connection_epoch: u64,
        _text: &str,
        _pending: &mut VecDeque<PendingRequest<()>>,
        _requests: &mut Vec<Request<()>>,
    ) -> Result<Control, Self::Error> {
        Ok(Control::Data)
    }
}

/// Every frame of every retained capture of the five venues, in file order.
pub fn corpus_frames() -> Vec<Vec<u8>> {
    let corpora = corpora();
    let mut files: Vec<PathBuf> = Vec::new();
    for venue in VENUES {
        for entry in std::fs::read_dir(corpora.join(venue)).expect("venue corpus directory") {
            let path = entry.expect("corpus entry").path().join("frames.bin");
            if path.is_file() {
                files.push(path);
            }
        }
    }
    files.sort();
    assert!(files.len() >= VENUES.len(), "every venue retains a capture");
    files.iter().flat_map(|path| capture_frames(path)).collect()
}

/// The frames of one retained capture: a count, then each frame's length and
/// bytes.
pub fn capture_frames(path: &Path) -> Vec<Vec<u8>> {
    let bytes = std::fs::read(path).expect("retained frames read");
    let count = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
    let mut offset = 4;
    let mut frames = Vec::with_capacity(count);
    for _ in 0..count {
        let len = u32::from_le_bytes(bytes[offset..offset + 4].try_into().unwrap()) as usize;
        offset += 4;
        frames.push(bytes[offset..offset + len].to_vec());
        offset += len;
    }
    assert_eq!(
        offset,
        bytes.len(),
        "{} ends after its frames",
        path.display()
    );
    frames
}

/// The retained captures' directory: `EXI_CORPORA` when set, else the
/// checkout's `corpora/`, as every other retained-capture case reads it.
pub fn corpora() -> PathBuf {
    exi_test::corpora::dir()
}

/// Raw deflate of one message with the tail removed. Without a kept context
/// the compressor starts afresh, so the message refers to no earlier one.
pub fn deflate(compressor: &mut Compress, message: &[u8], context_kept: bool) -> Vec<u8> {
    if !context_kept {
        compressor.reset();
    }
    let start = compressor.total_in();
    let mut output = Vec::with_capacity(message.len() / 2 + 64);
    loop {
        let consumed = usize::try_from(compressor.total_in() - start).unwrap();
        compressor
            .compress_vec(&message[consumed..], &mut output, FlushCompress::Sync)
            .expect("loopback compression");
        let consumed = usize::try_from(compressor.total_in() - start).unwrap();
        if consumed == message.len() && output.len() < output.capacity() {
            break;
        }
        output.reserve(output.capacity().max(64));
    }
    assert!(
        output.ends_with(&TAIL),
        "a sync flush ends with the empty block"
    );
    output.truncate(output.len() - TAIL.len());
    output
}

/// Inflates one message the way RFC 7692 asks a receiver to: its bytes and
/// the removed tail.
pub fn inflate(decompressor: &mut Decompress, compressed: &[u8]) -> Vec<u8> {
    let mut input = compressed.to_vec();
    input.extend_from_slice(&TAIL);
    let start = decompressor.total_in();
    let mut output = Vec::with_capacity(input.len() * 4 + 64);
    loop {
        let consumed = usize::try_from(decompressor.total_in() - start).unwrap();
        decompressor
            .decompress_vec(&input[consumed..], &mut output, FlushDecompress::Sync)
            .expect("EXI's message inflates under the agreed context");
        let consumed = usize::try_from(decompressor.total_in() - start).unwrap();
        if consumed == input.len() && output.len() < output.capacity() {
            break;
        }
        output.reserve(output.capacity());
    }
    output
}

/// One unmasked frame from the peer.
pub fn frame(fin: bool, rsv1: bool, opcode: u8, payload: &[u8], out: &mut Vec<u8>) {
    out.push((u8::from(fin) << 7) | (u8::from(rsv1) << 6) | opcode);
    match payload.len() {
        len @ 0..=125 => out.push(len as u8),
        len @ 126..=0xffff => {
            out.push(126);
            out.extend_from_slice(&(len as u16).to_be_bytes());
        }
        len => {
            out.push(127);
            out.extend_from_slice(&(len as u64).to_be_bytes());
        }
    }
    out.extend_from_slice(payload);
}

/// One frame from EXI, unmasked.
pub struct ClientFrame {
    pub fin: bool,
    pub rsv1: bool,
    pub opcode: u8,
    pub payload: Vec<u8>,
}

/// The peer's end of one connection, after its handshake.
pub struct Peer {
    stream: TcpStream,
    buffer: Vec<u8>,
}

impl Peer {
    /// Accepts one connection, checks the offer, and answers it.
    pub async fn accept(listener: &TcpListener, answer: Answer) -> Self {
        let (mut stream, _) = listener.accept().await.expect("EXI reaches the peer");
        let mut buffer = Vec::new();
        let header_end = loop {
            let mut chunk = [0_u8; 4096];
            let count = stream.read(&mut chunk).await.expect("handshake read");
            assert!(count > 0, "EXI closed before its handshake");
            buffer.extend_from_slice(&chunk[..count]);
            if let Some(end) = buffer.windows(4).position(|window| window == b"\r\n\r\n") {
                break end + 4;
            }
        };
        let request = std::str::from_utf8(&buffer[..header_end]).expect("handshake is text");
        let header = |name: &str| {
            request.lines().find_map(|line| {
                let (key, value) = line.split_once(':')?;
                key.eq_ignore_ascii_case(name)
                    .then(|| value.trim().to_owned())
            })
        };
        assert_eq!(
            header("sec-websocket-extensions").as_deref(),
            Some(OFFER),
            "EXI offers the library's fixed extension"
        );
        let key = header("sec-websocket-key").expect("EXI sends its key");
        let mut response = format!(
            "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: {}\r\n",
            derive_accept_key(key.as_bytes())
        );
        if let Some(extension) = answer.extension {
            response.push_str(&format!("Sec-WebSocket-Extensions: {extension}\r\n"));
        }
        response.push_str("\r\n");
        stream
            .write_all(response.as_bytes())
            .await
            .expect("handshake answer");
        buffer.drain(..header_end);
        Self { stream, buffer }
    }

    pub async fn read_frame(&mut self) -> ClientFrame {
        loop {
            if let Some((frame, used)) = parse_client_frame(&self.buffer) {
                self.buffer.drain(..used);
                return frame;
            }
            let mut chunk = [0_u8; 4096];
            let count = self.stream.read(&mut chunk).await.expect("peer read");
            assert!(count > 0, "EXI closed the connection");
            self.buffer.extend_from_slice(&chunk[..count]);
        }
    }

    /// Reads EXI's subscriptions and checks that each is compressed exactly
    /// when the answer accepted the offer, under the agreed client context.
    pub async fn read_subscriptions(&mut self, answer: Answer) {
        let mut kept = Decompress::new(false);
        for expected in SUBSCRIPTIONS {
            let message = self.read_frame().await;
            assert!(message.fin, "EXI sends each subscription in one frame");
            assert_eq!(message.opcode, 1, "EXI sends its subscription as text");
            assert_eq!(
                message.rsv1,
                answer.extension.is_some(),
                "EXI compresses its own messages exactly when the venue accepts"
            );
            let text = match (answer.extension, answer.client_context_kept) {
                (None, _) => message.payload,
                (Some(_), true) => inflate(&mut kept, &message.payload),
                (Some(_), false) => inflate(&mut Decompress::new(false), &message.payload),
            };
            assert_eq!(text, expected.as_bytes(), "EXI's subscription survives");
        }
    }

    pub async fn write(&mut self, bytes: &[u8]) {
        self.stream.write_all(bytes).await.expect("peer write");
    }
}

pub fn parse_client_frame(buffer: &[u8]) -> Option<(ClientFrame, usize)> {
    if buffer.len() < 2 {
        return None;
    }
    assert!(buffer[1] & 0x80 != 0, "EXI masks every frame");
    let (len, mut offset) = match buffer[1] & 0x7f {
        126 => (
            u16::from_be_bytes(buffer.get(2..4)?.try_into().unwrap()) as usize,
            4,
        ),
        127 => (
            u64::from_be_bytes(buffer.get(2..10)?.try_into().unwrap()) as usize,
            10,
        ),
        len => (usize::from(len), 2),
    };
    let mask: [u8; 4] = buffer.get(offset..offset + 4)?.try_into().unwrap();
    offset += 4;
    let payload = buffer.get(offset..offset + len)?;
    let payload = payload
        .iter()
        .enumerate()
        .map(|(index, byte)| byte ^ mask[index % 4])
        .collect();
    Some((
        ClientFrame {
            fin: buffer[0] & 0x80 != 0,
            rsv1: buffer[0] & 0x40 != 0,
            opcode: buffer[0] & 0x0f,
            payload,
        },
        offset + len,
    ))
}

/// Starts a session against a fresh loopback listener.
pub async fn start() -> (
    TcpListener,
    tokio::task::JoinHandle<()>,
    mpsc::Receiver<PublicSessionEvent>,
) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener binds");
    let url = format!("ws://{}", listener.local_addr().expect("loopback address"));
    let (session, events) = spawn_session(url);
    (listener, session, events)
}

/// Runs one session against `url` until it is aborted.
pub fn spawn_session(
    url: String,
) -> (
    tokio::task::JoinHandle<()>,
    mpsc::Receiver<PublicSessionEvent>,
) {
    let (commands, receiver) = mpsc::channel(1);
    let (sender, events) = mpsc::channel(1024);
    let session = tokio::spawn(async move {
        let _commands = commands;
        let _ = run_session(LoopbackVenue { url }, receiver, sender).await;
    });
    (session, events)
}

pub async fn next_frame(events: &mut mpsc::Receiver<PublicSessionEvent>) -> Vec<u8> {
    loop {
        match events.recv().await.expect("the session reports") {
            PublicSessionEvent::Frame { payload, .. } => return payload,
            PublicSessionEvent::ConnectionEnded { detail, .. } => {
                panic!("the connection ended: {detail}")
            }
            _ => {}
        }
    }
}
