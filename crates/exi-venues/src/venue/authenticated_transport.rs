/// Where an authenticated request died, which decides whether the venue may
/// have received it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AuthenticatedTransportFailurePhase {
    PreDispatchBuild,
    PreWriteConnect,
    WriteOrResponse,
    ResponseBody,
    UndecodableResponse,
}

impl AuthenticatedTransportFailurePhase {
    const fn label(self) -> &'static str {
        match self {
            Self::PreDispatchBuild => "pre_dispatch_build",
            Self::PreWriteConnect => "pre_write_connect",
            Self::WriteOrResponse => "write_or_response",
            Self::ResponseBody => "response_body",
            Self::UndecodableResponse => "undecodable_response",
        }
    }

    #[must_use]
    pub const fn fact_phase(self) -> exi_contract::v1::TransportFailurePhase {
        use exi_contract::v1::TransportFailurePhase;
        match self {
            Self::PreDispatchBuild => TransportFailurePhase::PreDispatchBuild,
            Self::PreWriteConnect => TransportFailurePhase::PreWriteConnect,
            Self::WriteOrResponse => TransportFailurePhase::WriteOrResponse,
            Self::ResponseBody => TransportFailurePhase::ResponseBody,
            Self::UndecodableResponse => TransportFailurePhase::UndecodableResponse,
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AuthenticatedTransportFailure {
    pub maybe_sent: bool,
    pub phase: AuthenticatedTransportFailurePhase,
}

pub fn send_failure(error: &reqwest::Error) -> AuthenticatedTransportFailure {
    if error.is_builder() {
        AuthenticatedTransportFailure {
            maybe_sent: false,
            phase: AuthenticatedTransportFailurePhase::PreDispatchBuild,
        }
    } else if error.is_connect() {
        AuthenticatedTransportFailure {
            maybe_sent: false,
            phase: AuthenticatedTransportFailurePhase::PreWriteConnect,
        }
    } else {
        AuthenticatedTransportFailure {
            maybe_sent: true,
            phase: AuthenticatedTransportFailurePhase::WriteOrResponse,
        }
    }
}

/// The failure as an error message: the phase it died in and what that means for acceptance.
pub fn failure_text(
    venue: &str,
    maybe_sent: bool,
    phase: AuthenticatedTransportFailurePhase,
) -> String {
    let phase = phase.label();
    let acceptance = if maybe_sent {
        "the venue may have accepted the request"
    } else {
        "the request never reached the venue"
    };
    format!("{venue} transport failed at {phase}; {acceptance}")
}

/// The venue refused a signed request because its timestamp fell outside the
/// venue's window. EXI resynchronizes its clock for later requests and answers
/// this request with the venue's refusal. It never resends: a retry is the
/// consumer's decision.
pub async fn answer_timestamp_refusal<T, E, Fut>(
    venue: &str,
    answer: Result<T, E>,
    is_timestamp_refusal: impl FnOnce(&E) -> bool,
    synchronize_clock: impl FnOnce() -> Fut,
) -> Result<T, E>
where
    E: std::fmt::Display,
    Fut: std::future::Future<Output = Result<(), E>>,
{
    match answer {
        Err(refusal) if is_timestamp_refusal(&refusal) => {
            if let Err(error) = synchronize_clock().await {
                tracing::warn!(
                    venue,
                    error = %error,
                    "clock synchronization after a venue timestamp refusal failed"
                );
            }
            Err(refusal)
        }
        answer => answer,
    }
}

pub const fn response_body_failure() -> AuthenticatedTransportFailure {
    AuthenticatedTransportFailure {
        maybe_sent: true,
        phase: AuthenticatedTransportFailurePhase::ResponseBody,
    }
}

#[derive(Debug, thiserror::Error)]
pub enum BoundedBodyError {
    #[error("venue response exceeds the configured byte bound")]
    TooLarge,
    #[error("venue response body transport failed")]
    Transport,
}

/// Preserve response bytes while bounding even chunked answers without a length.
pub async fn bounded_body(
    response: reqwest::Response,
    max_bytes: usize,
) -> Result<Vec<u8>, BoundedBodyError> {
    use futures_util::StreamExt;
    if response
        .content_length()
        .is_some_and(|length| length > max_bytes as u64)
    {
        return Err(BoundedBodyError::TooLarge);
    }
    let mut body = Vec::new();
    let mut chunks = response.bytes_stream();
    while let Some(chunk) = chunks.next().await {
        let chunk = chunk.map_err(|_| BoundedBodyError::Transport)?;
        if body
            .len()
            .checked_add(chunk.len())
            .is_none_or(|length| length > max_bytes)
        {
            return Err(BoundedBodyError::TooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

/// The URL-encoded form of an ordered parameter list, used as a query string
/// or a form body.
pub fn encode_form(parameters: &[(String, String)]) -> String {
    let mut serializer = url::form_urlencoded::Serializer::new(String::new());
    for (name, value) in parameters {
        serializer.append_pair(name, value);
    }
    serializer.finish()
}
