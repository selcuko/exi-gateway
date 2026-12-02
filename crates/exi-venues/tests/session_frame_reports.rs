//! Every text frame the shared public-session driver reads ends in exactly one
//! report: `Frame` for data, `ControlHandled` for anything else. The replay
//! tier counts the frames loopback writes and waits until EXI has counted as
//! many, so a frame with no report would hold a run until its bound. That
//! includes a frame that asks for a new connection and one the venue cannot
//! classify. Each ends its connection mid-stream, and its report follows the
//! connection's end, so the lane counts it after the end's statuses.

use std::collections::VecDeque;
use std::time::Duration;

use exi_venues::venue::public_session::{
    run_session, Control, PendingRequest, PublicSessionEvent, Request, SessionTarget, SessionVenue,
};
use exi_venues::venue::ReconnectPolicy;
use futures_util::{SinkExt, StreamExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_tungstenite::tungstenite::Message;

/// The text frames the loopback peer writes on its first and second
/// connection.
const FIRST: [&str; 3] = [r#"{"data":1}"#, r#"{"ignored":1}"#, r#"{"reconnect":1}"#];
const SECOND: [&str; 2] = [r#"{"data":2}"#, r#"{"unclassifiable":1}"#];

struct FakeSession {
    url: String,
}

impl SessionVenue for FakeSession {
    const NAME: &'static str = "Fake";

    type Command = ();
    type RequestKey = ();
    type Error = std::io::Error;

    fn first_connection_epoch(&self) -> u64 {
        1
    }

    fn reconnect_policy(&self) -> ReconnectPolicy {
        ReconnectPolicy::new(250, 30_000).expect("fake reconnect policy must be valid")
    }

    async fn connection_target(
        &mut self,
        _connection_epoch: u64,
    ) -> Result<SessionTarget<Self>, Self::Error> {
        Ok(SessionTarget {
            url: self.url.clone(),
            deflate: false,
            headers: &[],
            heartbeat: None,
            read_idle_timeout: None,
            lifetime: None,
        })
    }

    fn open_connection(
        &mut self,
        _requests: &mut Vec<Request<Self::RequestKey>>,
    ) -> Result<(), Self::Error> {
        Ok(())
    }

    fn command(
        &mut self,
        _command: Self::Command,
        _queued: &mut mpsc::Receiver<Self::Command>,
        _requests: &mut Vec<Request<Self::RequestKey>>,
    ) -> Result<Option<String>, Self::Error> {
        Ok(None)
    }

    fn classify(
        &mut self,
        _connection_epoch: u64,
        text: &str,
        _pending: &mut VecDeque<PendingRequest<Self::RequestKey>>,
        _requests: &mut Vec<Request<Self::RequestKey>>,
    ) -> Result<Control, Self::Error> {
        let frame: serde_json::Value =
            serde_json::from_str(text).expect("fake venue frame must be JSON");
        if frame["data"].is_u64() {
            Ok(Control::Data)
        } else if frame["ignored"].is_u64() {
            Ok(Control::Ignored)
        } else if frame["reconnect"].is_u64() {
            Ok(Control::Reconnect(
                "venue asked for a new connection".to_owned(),
            ))
        } else {
            Err(std::io::Error::other("unclassifiable fake venue frame"))
        }
    }
}

/// Writes `FIRST` on the first connection and `SECOND` on the next, then
/// reads until the session closes each one.
async fn serve(listener: TcpListener) {
    for frames in [&FIRST[..], &SECOND[..]] {
        let (stream, _) = listener.accept().await.expect("loopback accept");
        let mut socket = tokio_tungstenite::accept_async(stream)
            .await
            .expect("loopback WebSocket upgrade");
        for frame in frames {
            socket
                .send(Message::text((*frame).to_owned()))
                .await
                .expect("loopback write");
        }
        while let Some(Ok(_)) = socket.next().await {}
    }
}

#[tokio::test]
async fn every_text_frame_is_reported_once() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener must bind");
    let url = format!(
        "ws://{}",
        listener
            .local_addr()
            .expect("loopback address must be known")
    );
    let server = tokio::spawn(serve(listener));
    let (_commands, receiver) = mpsc::channel(1);
    let (sender, mut events) = mpsc::channel(16);
    let session = tokio::spawn(run_session(FakeSession { url }, receiver, sender));

    let mut reports = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), async {
        // Two connections end; the second's ending frame reports last.
        while reports.len() < FIRST.len() + SECOND.len() + 2 {
            match events
                .recv()
                .await
                .expect("driver must report until it stops")
            {
                PublicSessionEvent::Frame {
                    connection_epoch, ..
                } => reports.push(("frame", connection_epoch)),
                PublicSessionEvent::ControlHandled { connection_epoch } => {
                    reports.push(("control", connection_epoch));
                }
                PublicSessionEvent::ConnectionEnded {
                    connection_epoch, ..
                } => reports.push(("ended", connection_epoch)),
                _ => {}
            }
        }
    })
    .await
    .expect("both connections must end within five seconds");
    session.abort();
    let _ = session.await;
    server.abort();

    assert_eq!(
        reports,
        [
            ("frame", 1),
            ("control", 1),
            ("ended", 1),
            ("control", 1),
            ("frame", 2),
            ("ended", 2),
            ("control", 2),
        ],
        "one report per text frame, an ending frame's after its connection's end"
    );
}
