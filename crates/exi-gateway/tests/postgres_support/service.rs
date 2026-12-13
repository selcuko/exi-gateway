use std::collections::{BTreeMap, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::{HeaderMap, Method, StatusCode, Uri};
use axum::routing::{get, post};
use exi_contract::v1;
use exi_gateway::{
    AdministrationRuntime, CatalogRegistry, CredentialAuthority, ExecutionRuntime,
    ExecutionRuntimeError, ExiConfig, ExiGrpcHandlers, FactStore, PublicSupplementCache,
    RestAuthority, SafetyReservations, VenueEndpoints,
};
use futures_util::SinkExt;
use sha2::{Digest, Sha256};
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;

/// EXI's state root for every instance a loopback venue starts, as a host's
/// is for each EXI it runs; removed with the venue.
pub struct StateRoot(PathBuf);

impl StateRoot {
    pub fn temporary() -> Self {
        let root =
            std::env::temp_dir().join(format!("exi-state-{}", uuid::Uuid::new_v4().simple()));
        std::fs::create_dir(&root).unwrap();
        Self(root)
    }

    pub fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for StateRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

// Generated keys are accepted only with their own HMAC-SHA256 signature. A
// post-restart authenticated read therefore observes both stored key fields.
// Binance's signed-request shape is documented in docs/venues/binance.md.
pub struct Venue {
    pub materials: Vec<v1::CredentialMaterial>,
    pub state_root: StateRoot,
    loopback: Arc<Loopback>,
    origin: url::Url,
    user_stream: url::Url,
    task: tokio::task::JoinHandle<()>,
    user_stream_task: tokio::task::JoinHandle<()>,
}

/// The generated keys; the Spot open-order, USD-M open-order and USD-M position
/// rows a case sets between correction rounds; the Spot cancel answers in
/// request order; the Spot order rows an order read states; the USD-M trade
/// history, each row with its time in milliseconds; the USD-M orders the venue
/// states, by order ID; and the USD-M user-stream frames it sends.
struct Loopback {
    materials: Vec<v1::CredentialMaterial>,
    open_orders: Mutex<String>,
    futures_open_orders: Mutex<String>,
    futures_open_orders_gate: Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            tokio::sync::oneshot::Receiver<()>,
        )>,
    >,
    positions: Mutex<String>,
    cancel_answers: Mutex<VecDeque<(StatusCode, String)>>,
    spot_orders: Mutex<BTreeMap<i64, String>>,
    futures_trades: Mutex<Vec<(i64, String)>>,
    futures_orders: Mutex<BTreeMap<i64, String>>,
    user_stream: broadcast::Sender<String>,
}

impl Venue {
    pub async fn start() -> Self {
        let materials: Vec<_> = (0..2)
            .map(|_| v1::CredentialMaterial {
                api_key: uuid::Uuid::new_v4().simple().to_string(),
                api_secret: uuid::Uuid::new_v4().simple().to_string(),
                ..Default::default()
            })
            .collect();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let (user_stream_frames, _) = broadcast::channel(16);
        let loopback = Arc::new(Loopback {
            materials: materials.clone(),
            open_orders: Mutex::new("[]".into()),
            futures_open_orders: Mutex::new("[]".into()),
            futures_open_orders_gate: Mutex::new(None),
            positions: Mutex::new("[]".into()),
            cancel_answers: Mutex::new(VecDeque::new()),
            spot_orders: Mutex::new(BTreeMap::new()),
            futures_trades: Mutex::new(Vec::new()),
            futures_orders: Mutex::new(BTreeMap::new()),
            user_stream: user_stream_frames.clone(),
        });
        let app = axum::Router::new()
            .route("/sapi/v1/account/apiRestrictions", get(answer))
            .route("/api/v3/account", get(answer))
            .route("/api/v3/order", get(answer).delete(answer))
            .route("/api/v3/openOrders", get(answer))
            .route("/api/v3/myTrades", get(answer))
            .route("/fapi/v2/account", get(answer))
            .route("/fapi/v1/openOrders", get(answer))
            .route("/fapi/v2/positionRisk", get(answer))
            .route("/fapi/v1/userTrades", get(answer))
            .route("/fapi/v1/order", get(answer))
            .route(
                "/fapi/v1/listenKey",
                post(listen_key).put(listen_key).delete(listen_key),
            )
            .with_state(Arc::clone(&loopback));
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        // The USD-M user stream at the listen key's URL: every connected
        // session receives each frame a case sends.
        let user_stream_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let user_stream = format!("ws://{}", user_stream_listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let user_stream_task = tokio::spawn(async move {
            while let Ok((socket, _)) = user_stream_listener.accept().await {
                let mut frames = user_stream_frames.subscribe();
                tokio::spawn(async move {
                    let Ok(mut socket) = tokio_tungstenite::accept_async(socket).await else {
                        return;
                    };
                    while let Ok(frame) = frames.recv().await {
                        if socket.send(Message::text(frame)).await.is_err() {
                            return;
                        }
                    }
                });
            }
        });
        Self {
            materials,
            state_root: StateRoot::temporary(),
            loopback,
            origin,
            user_stream,
            task,
            user_stream_task,
        }
    }

    /// The rows the next Spot open-orders and USD-M position reads answer.
    pub fn answer_rows(&self, open_orders: &str, positions: &str) {
        *self.loopback.open_orders.lock().unwrap() = open_orders.to_owned();
        *self.loopback.positions.lock().unwrap() = positions.to_owned();
    }

    /// The next Spot cancel answer, in request order; an unqueued cancel is
    /// Binance's unknown-order refusal.
    pub fn answer_spot_cancel(&self, status: u16, body: &str) {
        self.loopback.cancel_answers.lock().unwrap().push_back((
            StatusCode::from_u16(status).expect("the test status is valid"),
            body.to_owned(),
        ));
    }

    /// The row a Spot order read of `order_id` answers.
    pub fn add_spot_order(&self, order_id: i64, row: String) {
        self.loopback
            .spot_orders
            .lock()
            .unwrap()
            .insert(order_id, row);
    }

    /// The rows the next USD-M open-orders read answers.
    pub fn answer_futures_open_orders(&self, open_orders: &str) {
        *self.loopback.futures_open_orders.lock().unwrap() = open_orders.to_owned();
    }

    /// Hold the next `/fapi/v1/openOrders` request after entering it until the
    /// returned sender fires.
    pub fn hold_futures_open_orders(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        tokio::sync::oneshot::Sender<()>,
    ) {
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        *self.loopback.futures_open_orders_gate.lock().unwrap() = Some((entered_tx, release_rx));
        (entered_rx, release_tx)
    }

    /// Add a row to the USD-M trade history, stated at `time_ms`.
    pub fn add_futures_trade(&self, time_ms: i64, row: String) {
        self.loopback
            .futures_trades
            .lock()
            .unwrap()
            .push((time_ms, row));
    }

    /// The row a USD-M order read of order `order_id` answers; the venue
    /// states no other order.
    pub fn add_futures_order(&self, order_id: i64, row: String) {
        self.loopback
            .futures_orders
            .lock()
            .unwrap()
            .insert(order_id, row);
    }

    /// Send one USD-M user-stream frame; the number of connected sessions it
    /// reached.
    pub fn send_futures_event(&self, frame: &str) -> usize {
        self.loopback
            .user_stream
            .send(frame.to_owned())
            .unwrap_or(0)
    }

    pub fn request(&self, index: usize) -> v1::CredentialRequest {
        v1::CredentialRequest {
            venue: v1::ExiVenue::Binance as i32,
            material: Some(self.materials[index].clone()),
            label: format!("generated key {index}"),
            account_uid: "postgres-case".into(),
            operator_expires_at: None,
        }
    }

    pub fn instance(&self) -> Instance {
        self.try_instance().unwrap()
    }

    /// An instance, or EXI's refusal to build its execution runtime.
    pub fn try_instance(&self) -> Result<Instance, ExecutionRuntimeError> {
        let ws = format!("ws://{}", self.origin.socket_addrs(|| None).unwrap()[0])
            .parse::<url::Url>()
            .unwrap();
        instance_for(
            v1::ExiVenue::Binance,
            self.state_root.path(),
            VenueEndpoints {
                spot_rest: self.origin.clone(),
                futures_rest: self.origin.clone(),
                spot_public_ws: ws.clone(),
                futures_public_ws: ws.clone(),
                spot_business_ws: ws.clone(),
                futures_business_ws: ws.clone(),
                spot_private_ws: ws,
                futures_private_ws: self.user_stream.clone(),
            },
        )
    }
}

/// EXI's runtime serving only `venue`, at the loopback `endpoints`, with its
/// state under `state_root`.
pub fn instance_for(
    venue: v1::ExiVenue,
    state_root: &Path,
    endpoints: VenueEndpoints,
) -> Result<Instance, ExecutionRuntimeError> {
    let mut config = ExiConfig::public().unwrap();
    config.venues.retain(|declared| declared.venue == venue);
    config.venues[0].endpoints_override = Some(endpoints);
    let rest = RestAuthority::new(
        &config.venues,
        "127.0.0.1".parse().unwrap(),
        SafetyReservations::default(),
        exi_gateway::WallClock::System,
    )
    .unwrap();
    let store = Arc::new(FactStore::from_env(4));
    let catalog = Arc::new(CatalogRegistry::new(&config).unwrap());
    let execution = Arc::new(ExecutionRuntime::from_config(
        &config,
        rest.clone(),
        store.clone(),
        catalog.clone(),
        state_root,
    )?);
    let administration =
        Arc::new(AdministrationRuntime::from_config(&config, rest.clone()).unwrap());
    let credentials = CredentialAuthority::new(
        config,
        execution.clone(),
        administration,
        rest.clone(),
        store.clone(),
    );
    let handlers = ExiGrpcHandlers::new(
        v1::BuildIdentity::default(),
        catalog,
        Arc::new(PublicSupplementCache::new()),
        Arc::clone(rest.transport_facts()),
        v1::ProducerIdentity::default(),
    )
    .with_execution(Arc::clone(&execution));
    Ok(Instance {
        store,
        execution,
        credentials,
        handlers,
    })
}

impl Drop for Venue {
    fn drop(&mut self) {
        self.task.abort();
        self.user_stream_task.abort();
    }
}

pub struct Instance {
    pub store: Arc<FactStore>,
    pub execution: Arc<ExecutionRuntime>,
    pub credentials: CredentialAuthority,
    pub handlers: ExiGrpcHandlers,
}

async fn answer(
    State(loopback): State<Arc<Loopback>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
) -> (StatusCode, String) {
    let key = headers
        .get("x-mbx-apikey")
        .and_then(|header| header.to_str().ok());
    let material = loopback
        .materials
        .iter()
        .find(|material| Some(material.api_key.as_str()) == key);
    let Some((material, (query, signature))) = material.zip(
        uri.query()
            .and_then(|query| query.rsplit_once("&signature=")),
    ) else {
        return (
            StatusCode::UNAUTHORIZED,
            r#"{"code":-2015,"msg":"test key refused"}"#.into(),
        );
    };
    // RFC 2104 with a generated 32-byte ASCII secret (shorter than SHA256's
    // 64-byte block). No EXI signing implementation computes this expectation.
    let mut inner = [0x36; 64];
    let mut outer = [0x5c; 64];
    for (index, byte) in material.api_secret.bytes().enumerate() {
        inner[index] ^= byte;
        outer[index] ^= byte;
    }
    let mut hash = Sha256::new();
    hash.update(inner);
    hash.update(query.as_bytes());
    let signed = Sha256::new()
        .chain_update(outer)
        .chain_update(hash.finalize())
        .finalize();
    if signature != format!("{signed:x}") {
        return (
            StatusCode::UNAUTHORIZED,
            r#"{"code":-1022,"msg":"test signature refused"}"#.into(),
        );
    }
    if method == Method::DELETE && uri.path() == "/api/v3/order" {
        return loopback
            .cancel_answers
            .lock()
            .unwrap()
            .pop_front()
            .unwrap_or((
                StatusCode::BAD_REQUEST,
                r#"{"code":-2011,"msg":"Unknown order sent."}"#.into(),
            ));
    }
    let body = match uri.path() {
        "/sapi/v1/account/apiRestrictions" => {
            r#"{"enableReading":true,"enableSpotAndMarginTrading":true,"enableWithdrawals":false,"ipRestrict":true}"#.into()
        }
        "/api/v3/account" => r#"{"uid":42}"#.into(),
        "/api/v3/order" => integer_parameter(query, "orderId")
            .and_then(|order_id| loopback.spot_orders.lock().unwrap().get(&order_id).cloned())
            .unwrap_or_else(|| ORDER_ROW.into()),
        "/api/v3/openOrders" => loopback.open_orders.lock().unwrap().clone(),
        "/fapi/v2/positionRisk" => loopback.positions.lock().unwrap().clone(),
        "/fapi/v1/openOrders" => {
            let gate = loopback.futures_open_orders_gate.lock().unwrap().take();
            if let Some((entered, release)) = gate {
                let _ = entered.send(());
                let _ = release.await;
            }
            loopback.futures_open_orders.lock().unwrap().clone()
        }
        "/fapi/v2/account" => "{}".into(),
        "/api/v3/myTrades" => "[]".into(),
        "/fapi/v1/userTrades" => futures_trades(&loopback, query),
        "/fapi/v1/order" => {
            let order = integer_parameter(query, "orderId")
                .and_then(|id| loopback.futures_orders.lock().unwrap().get(&id).cloned());
            match order {
                Some(row) => row,
                None => {
                    return (
                        StatusCode::BAD_REQUEST,
                        r#"{"code":-2013,"msg":"Order does not exist."}"#.into(),
                    )
                }
            }
        }
        _ => unreachable!(),
    };
    (StatusCode::OK, body)
}

/// The integer a signed query carries under `name`.
fn integer_parameter(query: &str, name: &str) -> Option<i64> {
    query
        .split('&')
        .find_map(|pair| pair.strip_prefix(name)?.strip_prefix('='))
        .and_then(|value| value.parse::<i64>().ok())
}

/// The USD-M trades a `userTrades` read asks for: those stated from its
/// `startTime` through its `endTime`, oldest first, at most `limit` of them.
fn futures_trades(loopback: &Loopback, query: &str) -> String {
    let parameter = |name: &str| integer_parameter(query, name);
    let start = parameter("startTime").unwrap_or(i64::MIN);
    let end = parameter("endTime").unwrap_or(i64::MAX);
    let limit = parameter("limit")
        .and_then(|limit| usize::try_from(limit).ok())
        .unwrap_or(500);
    let mut trades: Vec<(i64, String)> = loopback
        .futures_trades
        .lock()
        .unwrap()
        .iter()
        .filter(|(time, _)| *time >= start && *time <= end)
        .cloned()
        .collect();
    trades.sort_by_key(|(time, _)| *time);
    trades.truncate(limit);
    let rows: Vec<String> = trades.into_iter().map(|(_, row)| row).collect();
    format!("[{}]", rows.join(","))
}

/// Binance names the USD-M listen key by the request's API key alone.
async fn listen_key(
    State(loopback): State<Arc<Loopback>>,
    headers: HeaderMap,
) -> (StatusCode, String) {
    let key = headers
        .get("x-mbx-apikey")
        .and_then(|header| header.to_str().ok());
    if !loopback
        .materials
        .iter()
        .any(|material| Some(material.api_key.as_str()) == key)
    {
        return (
            StatusCode::UNAUTHORIZED,
            r#"{"code":-2015,"msg":"test key refused"}"#.into(),
        );
    }
    (
        StatusCode::OK,
        r#"{"listenKey":"loopback-listen-key"}"#.into(),
    )
}

/// One resting Spot limit order in Binance's order-row shape.
pub const ORDER_ROW: &str = r#"{"symbol":"BTCUSDT","orderId":21,"clientOrderId":"bn_a1_BTCUSDT_t0000000000000001","price":"12345.1234567890123456","origQty":"0.0000000000000001","executedQty":"0","cummulativeQuoteQty":"0","status":"NEW","timeInForce":"GTC","type":"LIMIT","side":"BUY","time":1767225600000,"updateTime":1767225600000,"isWorking":true}"#;
