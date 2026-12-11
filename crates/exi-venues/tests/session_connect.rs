//! A public connection attempt that never finishes opening is abandoned at the
//! driver's connection deadline and retried on the reconnect backoff.
//!
//! A network change can leave a name lookup or a TLS handshake waiting with no
//! error and no socket to report on, so the deadline is what keeps a session
//! reconnecting. The loopback peer accepts the first connection and never
//! answers its upgrade; the session must time that attempt out, then open the
//! next connection and report it.

use std::collections::VecDeque;
use std::time::Duration;

use exi_venues::venue::public_session::{
    run_session, Control, PendingRequest, PublicSessionEvent, Request, SessionTarget, SessionVenue,
};
use exi_venues::venue::ReconnectPolicy;
use futures_util::StreamExt;
use tokio::net::TcpListener;
use tokio::sync::mpsc;

/// The shortened bound this case runs under, so the case stays fast.
const CONNECT_TIMEOUT: Duration = Duration::from_millis(250);

struct FakeSession {
    url: String,
}

impl SessionVenue for FakeSession {
    const NAME: &'static str = "Fake";
    const CONNECT_TIMEOUT: Duration = CONNECT_TIMEOUT;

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
        _text: &str,
        _pending: &mut VecDeque<PendingRequest<Self::RequestKey>>,
        _requests: &mut Vec<Request<Self::RequestKey>>,
    ) -> Result<Control, Self::Error> {
        Ok(Control::Data)
    }
}

/// Accepts the first connection and never answers its upgrade, keeping the
/// socket open; completes the upgrade of the next connection it accepts.
async fn serve(listener: TcpListener) {
    let (hung, _) = listener
        .accept()
        .await
        .expect("the loopback peer must accept the hung connection");
    let _hung = hung;
    let (stream, _) = listener
        .accept()
        .await
        .expect("the loopback peer must accept the retried connection");
    let mut socket = tokio_tungstenite::accept_async(stream)
        .await
        .expect("the retried connection must complete its upgrade");
    while let Some(Ok(_)) = socket.next().await {}
}

#[tokio::test]
async fn a_connection_attempt_that_does_not_open_is_abandoned_and_retried() {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("loopback listener must bind");
    let address = listener
        .local_addr()
        .expect("loopback address must be known");
    let server = tokio::spawn(serve(listener));

    let (_commands, receiver) = mpsc::channel(1);
    let (sender, mut events) = mpsc::channel(16);
    let session = tokio::spawn(run_session(
        FakeSession {
            url: format!("ws://{address}"),
        },
        receiver,
        sender,
    ));

    let mut deadline_detail = None;
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match events
                .recv()
                .await
                .expect("the driver must report until it stops")
            {
                PublicSessionEvent::ConnectionEnded { detail, .. } => {
                    if detail.contains("did not complete") {
                        deadline_detail = Some(detail);
                    }
                }
                PublicSessionEvent::Connected {
                    connection_epoch,
                    reconnected,
                } => {
                    assert_eq!(connection_epoch, 1);
                    assert!(
                        !reconnected,
                        "no connection opened before the one the case expects"
                    );
                    break;
                }
                _ => {}
            }
        }
    })
    .await
    .expect("the session must retry the connection within five seconds");

    let detail = deadline_detail.expect("the hung attempt must end at the connection deadline");
    assert!(
        detail.contains("250ms"),
        "the deadline must name its bound, got: {detail}"
    );
    session.abort();
    let _ = session.await;
    server.abort();
}
