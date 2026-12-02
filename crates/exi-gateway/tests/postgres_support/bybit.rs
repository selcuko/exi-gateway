//! Bybit's private surface at loopback: the REST reads a unified account's
//! correction round makes, and a private WebSocket that accepts EXI's
//! authentication and subscription and relays the frames a case sends. The
//! answers follow Bybit's documented response shapes
//! (`docs/venues/bybit.md`); signatures are not checked.

use std::sync::{Arc, Mutex};

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, Uri};
use axum::routing::get;
use exi_contract::v1;
use exi_gateway::VenueEndpoints;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use tokio::sync::broadcast;
use tokio_tungstenite::tungstenite::Message;

use super::service::{instance_for, Instance, StateRoot};

/// The BTCUSDT rows of a retained Bybit linear catalog and a retained Bybit
/// spot catalog.
const LINEAR_CATALOG_ROW: &str = r#"{"symbol":"BTCUSDT","contractType":"LinearPerpetual","status":"Trading","baseCoin":"BTC","quoteCoin":"USDT","launchTime":"1584230400000","deliveryTime":"0","deliveryFeeRate":"","priceScale":"2","leverageFilter":{"minLeverage":"1","maxLeverage":"150.00","leverageStep":"0.01"},"priceFilter":{"minPrice":"0.10","maxPrice":"1999999.80","tickSize":"0.10"},"lotSizeFilter":{"maxOrderQty":"1500.000","minOrderQty":"0.001","qtyStep":"0.001","postOnlyMaxOrderQty":"1500.000","maxMktOrderQty":"150.000","minNotionalValue":"5"},"unifiedMarginTrade":true,"fundingInterval":480,"settleCoin":"USDT","copyTrading":"both","upperFundingRate":"0.00333","lowerFundingRate":"-0.00333","isPreListing":false,"preListingInfo":null,"riskParameters":{"priceLimitRatioX":"0.01","priceLimitRatioY":"0.02"},"displayName":"BTCUSDT","symbolType":"","forbidUplWithdrawal":false,"symbolId":5,"fullName":"Bitcoin","marketRegion":"","underlyingTicker":"","tags":[]}"#;
const SPOT_CATALOG_ROW: &str = r#"{"symbolId":9,"symbol":"BTCUSDT","baseCoin":"BTC","quoteCoin":"USDT","innovation":"0","status":"Trading","marginTrading":"utaOnly","stTag":"0","lotSizeFilter":{"basePrecision":"0.000001","quotePrecision":"0.0000001","minOrderQty":"0.000001","maxOrderQty":"230","minOrderAmt":"5","maxOrderAmt":"8000000","maxLimitOrderQty":"230","maxMarketOrderQty":"120","postOnlyMaxLimitOrderSize":"1150"},"priceFilter":{"tickSize":"0.1"},"riskParameters":{"priceLimitRatioX":"0.005","priceLimitRatioY":"0.01"},"symbolType":"","xstockMultiplier":"1"}"#;

pub struct BybitVenue {
    material: v1::CredentialMaterial,
    state_root: StateRoot,
    loopback: Arc<Loopback>,
    origin: url::Url,
    private_ws: url::Url,
    tasks: Vec<tokio::task::JoinHandle<()>>,
}

/// The coin rows the wallet-balance read answers, the rows the position read
/// answers, and the private frames a case sends.
struct Loopback {
    api_key: String,
    coins: Mutex<String>,
    positions: Mutex<String>,
    frames: broadcast::Sender<String>,
}

impl BybitVenue {
    pub async fn start() -> Self {
        let material = v1::CredentialMaterial {
            api_key: uuid::Uuid::new_v4().simple().to_string(),
            api_secret: uuid::Uuid::new_v4().simple().to_string(),
            ..Default::default()
        };
        let (frames, _) = broadcast::channel(16);
        let loopback = Arc::new(Loopback {
            api_key: material.api_key.clone(),
            coins: Mutex::new("[]".into()),
            positions: Mutex::new("[]".into()),
            frames: frames.clone(),
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let origin = format!("http://{}", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let app = axum::Router::new()
            .route("/v5/market/instruments-info", get(answer))
            .route("/v5/user/query-api", get(answer))
            .route("/v5/account/wallet-balance", get(answer))
            .route("/v5/position/list", get(answer))
            .route("/v5/order/realtime", get(answer))
            .route("/v5/execution/list", get(answer))
            .with_state(Arc::clone(&loopback));
        let rest = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let ws_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let private_ws = format!("ws://{}", ws_listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let ws = tokio::spawn(async move {
            while let Ok((socket, _)) = ws_listener.accept().await {
                tokio::spawn(private_session(socket, frames.clone()));
            }
        });
        Self {
            material,
            state_root: StateRoot::temporary(),
            loopback,
            origin,
            private_ws,
            tasks: vec![rest, ws],
        }
    }

    /// The coin rows of the next wallet-balance answer, as a JSON array.
    pub fn answer_coins(&self, coins: &str) {
        *self.loopback.coins.lock().unwrap() = coins.to_owned();
    }

    /// The rows of the next linear position answer, as a JSON array.
    pub fn answer_positions(&self, positions: &str) {
        *self.loopback.positions.lock().unwrap() = positions.to_owned();
    }

    /// Send one private frame; the number of subscribed sessions it reached.
    pub fn send_private_frame(&self, frame: &str) -> usize {
        self.loopback.frames.send(frame.to_owned()).unwrap_or(0)
    }

    pub fn request(&self, account_uid: &str) -> v1::CredentialRequest {
        v1::CredentialRequest {
            venue: v1::ExiVenue::Bybit as i32,
            material: Some(self.material.clone()),
            label: "generated key".into(),
            account_uid: account_uid.into(),
            operator_expires_at: None,
        }
    }

    pub fn instance(&self) -> Instance {
        instance_for(
            v1::ExiVenue::Bybit,
            self.state_root.path(),
            VenueEndpoints {
                spot_rest: self.origin.clone(),
                futures_rest: self.origin.clone(),
                spot_public_ws: self.private_ws.clone(),
                futures_public_ws: self.private_ws.clone(),
                spot_business_ws: self.private_ws.clone(),
                futures_business_ws: self.private_ws.clone(),
                spot_private_ws: self.private_ws.clone(),
                futures_private_ws: self.private_ws.clone(),
            },
        )
        .unwrap()
    }
}

impl Drop for BybitVenue {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
    }
}

fn success(result: &str) -> String {
    format!(
        r#"{{"retCode":0,"retMsg":"OK","result":{result},"retExtInfo":{{}},"time":1767225600000}}"#
    )
}

async fn answer(
    State(loopback): State<Arc<Loopback>>,
    uri: Uri,
    headers: HeaderMap,
) -> (StatusCode, String) {
    let category = uri
        .query()
        .and_then(|query| {
            url::form_urlencoded::parse(query.as_bytes())
                .find(|(key, _)| key == "category")
                .map(|(_, value)| value.into_owned())
        })
        .unwrap_or_default();
    if uri.path() == "/v5/market/instruments-info" {
        let row = if category == "spot" {
            SPOT_CATALOG_ROW
        } else {
            LINEAR_CATALOG_ROW
        };
        return (
            StatusCode::OK,
            success(&format!(
                r#"{{"category":"{category}","list":[{row}],"nextPageCursor":""}}"#
            )),
        );
    }
    if headers
        .get("x-bapi-api-key")
        .and_then(|header| header.to_str().ok())
        != Some(loopback.api_key.as_str())
    {
        return (
            StatusCode::UNAUTHORIZED,
            r#"{"retCode":10003,"retMsg":"API key is invalid."}"#.into(),
        );
    }
    let result = match uri.path() {
        "/v5/user/query-api" => r#"{"readOnly":0,"permissions":{"ContractTrade":["Order","Position"],"Spot":["SpotTrade"],"Wallet":["AccountTransfer"]},"ips":["127.0.0.1"],"expiredAt":""}"#.to_owned(),
        "/v5/account/wallet-balance" => format!(
            r#"{{"list":[{{"accountType":"UNIFIED","coin":{}}}]}}"#,
            loopback.coins.lock().unwrap()
        ),
        "/v5/position/list" => format!(
            r#"{{"category":"linear","list":{},"nextPageCursor":""}}"#,
            loopback.positions.lock().unwrap()
        ),
        "/v5/order/realtime" | "/v5/execution/list" => {
            format!(r#"{{"category":"{category}","list":[],"nextPageCursor":""}}"#)
        }
        _ => unreachable!(),
    };
    (StatusCode::OK, success(&result))
}

/// One private connection: acknowledge authentication, subscription and
/// pings as Bybit does, and relay every frame a case sends once the session
/// has subscribed.
async fn private_session(socket: tokio::net::TcpStream, sender: broadcast::Sender<String>) {
    let Ok(socket) = tokio_tungstenite::accept_async(socket).await else {
        return;
    };
    let (mut sink, mut source) = socket.split();
    let mut frames: Option<broadcast::Receiver<String>> = None;
    loop {
        let next_frame = async {
            match frames.as_mut() {
                Some(frames) => frames.recv().await,
                None => std::future::pending().await,
            }
        };
        let (outgoing, subscribed) = tokio::select! {
            message = source.next() => {
                let Some(Ok(Message::Text(text))) = message else {
                    return;
                };
                let request: Value = serde_json::from_str(&text).unwrap_or_default();
                match request["op"].as_str() {
                    Some("auth") => (r#"{"success":true,"ret_msg":"","op":"auth","conn_id":"loopback"}"#.to_owned(), false),
                    Some("subscribe") => (r#"{"success":true,"ret_msg":"","op":"subscribe","conn_id":"loopback"}"#.to_owned(), true),
                    Some("ping") => (r#"{"success":true,"ret_msg":"pong","op":"pong","conn_id":"loopback"}"#.to_owned(), false),
                    _ => continue,
                }
            }
            frame = next_frame => {
                let Ok(frame) = frame else {
                    return;
                };
                (frame, false)
            }
        };
        if subscribed {
            frames = Some(sender.subscribe());
        }
        if sink.send(Message::text(outgoing)).await.is_err() {
            return;
        }
    }
}
