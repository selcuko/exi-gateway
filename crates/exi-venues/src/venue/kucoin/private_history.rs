//! Bounded Classic account reads. Native cursors bind the original query.
use super::history::{decimal, field};
use super::orders::{data, string};
use super::{
    KucoinExecutionCodec, KucoinHttpMethod, KucoinParameterValue, KucoinRatePool, KucoinRestCall,
    KucoinRestClient,
};
use crate::namespaces::Namespaces;
use crate::venue::dispatch::{
    decode_error, plan_error, producer_timestamp_ms, row_refusal, timestamp_ms,
};
use crate::venue::language::{CallScope, DispatchFailure, ExecutionCall, ExecutionReply};
use crate::{RestAuthority, RestWorkClass};
use exi_contract::{v1, ValidateContract};
use serde_json::value::RawValue;
use std::collections::BTreeMap;
const HISTORY_DEADLINE: std::time::Duration = std::time::Duration::from_secs(30);
type Fields = BTreeMap<String, Box<RawValue>>;
fn p(k: &str, v: impl Into<String>) -> (String, KucoinParameterValue) {
    (k.to_owned(), KucoinParameterValue::Text(v.into()))
}
fn read_call(
    path: &str,
    parameters: Vec<(String, KucoinParameterValue)>,
    weight: u32,
    management: bool,
) -> KucoinRestCall {
    KucoinRestCall::new(
        path,
        KucoinHttpMethod::Get,
        v1::MarketType::Spot,
        parameters,
        true,
        if management {
            KucoinRatePool::Management
        } else {
            KucoinRatePool::Spot
        },
        weight,
        RestWorkClass::Reconciliation,
    )
}
fn unsupported(op: v1::ExecutionOperation, detail: &str) -> DispatchFailure {
    DispatchFailure::operation(crate::venue::language::unsupported_failure(op, detail))
}
fn parse<T: serde::de::DeserializeOwned>(raw: &RawValue) -> Result<T, DispatchFailure> {
    serde_json::from_str(raw.get()).map_err(|e| decode_error(None, Some(&e)))
}
fn num(row: &Fields, k: &str) -> Result<i64, DispatchFailure> {
    string(row, k, None)?
        .parse()
        .map_err(|e| decode_error(None, Some(&e)))
}
fn money(row: &Fields, k: &str) -> Result<v1::ExactDecimal, DispatchFailure> {
    field(row, k)
        .and_then(decimal)
        .map_err(|_| decode_error(None, None))
}
fn scope(
    scope: Option<&v1::ExecutionAccountScope>,
    op: v1::ExecutionOperation,
) -> Result<&v1::ExecutionAccountScope, DispatchFailure> {
    let scope = scope.ok_or_else(|| plan_error("missing account scope".into(), None))?;
    if ![
        v1::WalletKind::Spot as i32,
        v1::WalletKind::CrossMargin as i32,
        v1::WalletKind::Funding as i32,
    ]
    .contains(&scope.wallet)
    {
        return Err(unsupported(
            op,
            "KuCoin futures/private UTA and isolated product lanes remain excluded",
        ));
    }
    Ok(scope)
}
fn window(
    start: Option<&v1::Timestamp>,
    end: Option<&v1::Timestamp>,
    next: Option<&v1::PrivateHistoryContinuation>,
) -> Result<(i64, i64), DispatchFailure> {
    let (start, end) = next.map_or((start, end), |n| {
        (n.start_time.as_ref(), n.end_time_exclusive.as_ref())
    });
    let start = start.ok_or_else(|| plan_error("missing history start".into(), None))?;
    let end = end.ok_or_else(|| plan_error("missing history end".into(), None))?;
    if crate::clock::timestamp_scalar(start) % 1_000_000 != 0
        || crate::clock::timestamp_scalar(end) % 1_000_000 != 0
    {
        return Err(plan_error(
            "Classic private history requires millisecond-aligned bounds".into(),
            None,
        ));
    }
    Ok((
        timestamp_ms(start).map_err(|e| plan_error(e, None))?,
        timestamp_ms(end).map_err(|e| plan_error(e, None))?,
    ))
}
fn cursor(
    next: Option<&v1::PrivateHistoryContinuation>,
) -> Result<Option<String>, DispatchFailure> {
    next.map(|n| {
        String::from_utf8(n.native_cursor.clone()).map_err(|e| plan_error(e.to_string(), None))
    })
    .transpose()
}
fn next(
    start: Option<&v1::Timestamp>,
    end: Option<&v1::Timestamp>,
    fingerprint: Vec<u8>,
    previous: Option<&v1::PrivateHistoryContinuation>,
    native: String,
) -> Result<Option<v1::PrivateHistoryContinuation>, DispatchFailure> {
    if native.is_empty() || previous.is_some_and(|p| p.native_cursor == native.as_bytes()) {
        return Err(plan_error(
            "native history cursor does not advance".into(),
            None,
        ));
    }
    Ok(Some(v1::PrivateHistoryContinuation {
        start_time: start.cloned(),
        end_time_exclusive: end.cloned(),
        query_fingerprint_sha256: fingerprint,
        native_cursor: native.into_bytes(),
        boundary_native_ids: Vec::new(),
    }))
}
fn page_number(raw: Option<String>) -> Result<u32, DispatchFailure> {
    raw.map_or(Ok(1), |s| {
        s.parse::<u32>()
            .map_err(|e| plan_error(e.to_string(), None))
    })
    .and_then(|p| {
        if p > 0 {
            Ok(p)
        } else {
            Err(plan_error("native page must be positive".into(), None))
        }
    })
}
fn source_time(value: i64) -> v1::Timestamp {
    v1::Timestamp {
        epoch_value: value,
        unit: v1::TimeUnit::Milliseconds as i32,
        kind: v1::TimestampKind::SourceEvent as i32,
    }
}

pub async fn execute(
    client: &KucoinRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    call: &ExecutionCall,
    now: i64,
    namespaces: &Namespaces,
) -> Result<ExecutionReply, DispatchFailure> {
    call.validate_contract()
        .map_err(|e| plan_error(e.to_string(), None))?;
    let deadline = caller.deadline().map_or_else(
        || tokio::time::Instant::now() + HISTORY_DEADLINE,
        |deadline| deadline.min(tokio::time::Instant::now() + HISTORY_DEADLINE),
    );
    tokio::time::timeout_at(
        deadline,
        execute_bounded(client, authority, caller, account, call, now, namespaces),
    )
    .await
    .map_err(|_| {
        DispatchFailure::operation(crate::venue::language::retryable_failure(
            crate::venue::language::dependency_problem(
                "Classic private history exceeded its thirty-second deadline",
            ),
        ))
    })?
}

async fn execute_bounded(
    client: &KucoinRestClient,
    authority: &RestAuthority,
    caller: CallScope<'_>,
    account: &v1::AccountIdentity,
    call: &ExecutionCall,
    now: i64,
    namespaces: &Namespaces,
) -> Result<ExecutionReply, DispatchFailure> {
    let observed = Some(producer_timestamp_ms(now));
    match call{
        ExecutionCall::GetOrderHistory(r)=>{
            let scope=scope(r.account_scope.as_ref(),call.operation())?;
            if scope.wallet==v1::WalletKind::Funding as i32{return Err(unsupported(call.operation(),"funding wallets have no orders"));}
            let instrument=r.instrument.as_ref().ok_or_else(||plan_error("Classic order history requires one instrument".into(),None))?;
            super::execution::require_scope(scope,instrument).map_err(|e|plan_error(e.to_string(),None))?;
            let n=super::execution::mapping(instrument).map_err(|e|plan_error(e.to_string(),None))?;
            let (start,end)=window(r.start_time.as_ref(),r.end_time_exclusive.as_ref(),r.continuation.as_ref())?;
            if !r.native_kinds.iter().all(|k|["filled","canceled"].contains(&k.as_str())){return Err(unsupported(call.operation(),"order native kinds are filled or canceled"));}
            let retention=if scope.wallet==v1::WalletKind::CrossMargin as i32 || r.native_kinds==["filled"]{7}else{2};
            if start<now-retention*86_400_000{return Err(unsupported(call.operation(),"Classic canceled orders retain two days; filled-only history retains seven days"));}
            let cap=r.page_size.min(100);let mut parameters=vec![p("symbol",n.native_symbol.clone()),p("startAt",start.to_string()),p("endAt",(end-1).to_string()),p("limit",cap.to_string())];
            if let Some(id)=cursor(r.continuation.as_ref())?{parameters.push(p("lastId",id));}
            let plan=read_call(if scope.wallet==v1::WalletKind::CrossMargin as i32{"/api/v3/hf/margin/orders/done"}else{"/api/v1/hf/orders/done"},parameters,if scope.wallet==v1::WalletKind::CrossMargin as i32{10}else{2},false);
            let body=super::dispatch::send_kucoin(client,authority,caller,account,&plan,None).await?;
            let raw:Fields=parse(&data(&body,None)?)?;let rows:Vec<Box<RawValue>>=parse(field(&raw,"items").map_err(|_|decode_error(None,None))?)?;
            if rows.len()>cap as usize{return Err(decode_error(None,None));}let more=rows.len()==cap as usize;
            let continuation=if more{next(r.start_time.as_ref(),r.end_time_exclusive.as_ref(),r.query_fingerprint(),r.continuation.as_ref(),string(&raw,"lastId",None)?)?}else{None};
            let mut records=Vec::new();let mut refused_rows=Vec::new();for row in rows{
                let decoded=(||{let raw:Fields=parse(&row)?;let fields:serde_json::Map<String,serde_json::Value>=crate::venue::authenticated_from_slice(row.get().as_bytes()).map_err(|e|decode_error(None,Some(&e)))?;
                    let record=super::response::decode_order(&fields,&raw,instrument,Some(scope),now).map_err(|e|decode_error(None,Some(&e)))?;
                    let t=record.source_time.as_ref().ok_or_else(||decode_error(None,None))?;
                    let t=timestamp_ms(t).map_err(|e|plan_error(e,None))?;
                    if t<start || t>=end{return Err(decode_error(None,None));}Ok(record)})();
                match decoded{Ok(mut record)=>{
                    let owner=namespaces.owner(account.venue,record.order.as_ref().and_then(|o|o.client_order_id.as_deref()).ok_or_else(||decode_error(None,None))?);
                    if r.context.as_ref().and_then(|c|c.namespace.as_deref()).is_some_and(|namespace|namespace!=owner){continue;}
                    record.namespace=Some(owner);let kind=if record.terminal_reason==Some(v1::TerminalOrderReason::Filled as i32){"filled"}else{"canceled"};if r.native_kinds.is_empty()||r.native_kinds.iter().any(|k|k==kind){records.push(record);}},Err(_)=>refused_rows.push(row_refusal(row.get().to_owned(),"closed order cannot be represented with its native identity/economics"))}
            }
            Ok(ExecutionReply::GetOrderHistory(v1::GetOrderHistoryResult{outcome:Some(v1::get_order_history_result::Outcome::Page(v1::OrderHistoryPage{account_scope:r.account_scope.clone(),records,continuation,observed_at:observed,freshness:None,refused_rows}))}))
        }
        ExecutionCall::GetAccountLedger(r)=>{
            if r.context.as_ref().and_then(|c|c.namespace.as_ref()).is_some(){return Err(unsupported(call.operation(),"Classic ledger rows cannot prove consumer ownership; select whole-account scope"));}
            let scope=scope(r.account_scope.as_ref(),call.operation())?;
            if r.instrument.is_some() || r.native_kinds.len()>1{return Err(unsupported(call.operation(),"Classic ledgers support wallet scope and at most one native business-type filter"));}
            let (start,end)=window(r.start_time.as_ref(),r.end_time_exclusive.as_ref(),r.continuation.as_ref())?;
            let funding=scope.wallet==v1::WalletKind::Funding as i32;
            let retention_days=match scope.wallet{w if w==v1::WalletKind::Spot as i32=>Some(7),w if w==v1::WalletKind::CrossMargin as i32=>Some(3),_=>None};
            if let Some(days)=retention_days{
                let earliest_ms=now-days*86_400_000;
                if start<earliest_ms{return Err(unsupported(call.operation(),&format!("Classic ledger history retains {days} days; requested [{start}, {end}) ms includes unavailable [{start}, {}) ms",end.min(earliest_ms))));}
            }
            let cap=r.page_size.min(if funding{500}else{200});let mut parameters=vec![p("startAt",start.to_string()),p("endAt",(end-1).to_string())];
            let page=if funding{let page=page_number(cursor(r.continuation.as_ref())?)?;parameters.push(p("currentPage",page.to_string()));parameters.push(p("pageSize",cap.to_string()));Some(page)}else{parameters.push(p("limit",cap.to_string()));if let Some(id)=cursor(r.continuation.as_ref())?{parameters.push(p("lastId",id));}None};
            if let Some(kind)=r.native_kinds.first(){parameters.push(p("bizType",kind));}
            let path=match v1::WalletKind::try_from(scope.wallet).map_err(|e|plan_error(e.to_string(),None))?{v1::WalletKind::Spot=>"/api/v1/hf/accounts/ledgers",v1::WalletKind::CrossMargin=>"/api/v3/hf/margin/account/ledgers",_=>"/api/v1/accounts/ledgers"};
            let body=super::dispatch::send_kucoin(client,authority,caller,account,&read_call(path,parameters,2,funding),None).await?;
            let data=data(&body,None)?;
            let (rows,more)=if funding{let raw:Fields=parse(&data)?;let rows:Vec<Box<RawValue>>=parse(field(&raw,"items").map_err(|_|decode_error(None,None))?)?;let current=num(&raw,"currentPage")?;let total=num(&raw,"totalPage")?;if current!=i64::from(page.expect("native page")) || total<current && !rows.is_empty(){return Err(decode_error(None,None));}(rows,current<total)}else{let rows:Vec<Box<RawValue>>=parse(&data)?;let more=rows.len()==cap as usize;(rows,more)};
            if rows.len()>cap as usize{return Err(decode_error(None,None));}
            let last_id=rows.last().map(|row|parse::<Fields>(row).and_then(|r|string(&r,"id",None))).transpose()?;
            let continuation=if more{let cursor=if let Some(page)=page{page.checked_add(1).ok_or_else(||decode_error(None,None))?.to_string()}else{last_id.ok_or_else(||decode_error(None,None))?};next(r.start_time.as_ref(),r.end_time_exclusive.as_ref(),r.query_fingerprint(),r.continuation.as_ref(),cursor)?}else{None};
            let mut records=Vec::new();let mut refused_rows=Vec::new();for row in rows{
                let record=(||{let row:Fields=parse(&row)?;let wallet=string(&row,"accountType",None)?;let expected=match scope.wallet{w if w==v1::WalletKind::Spot as i32=>"TRADE_HF",w if w==v1::WalletKind::CrossMargin as i32=>"MARGIN_V2",_=>"MAIN"};
                    if wallet!=expected && !(scope.wallet==v1::WalletKind::CrossMargin as i32 && wallet=="MARGIN"){return Err(decode_error(None,None));}
                    let t=num(&row,"createdAt")?;if t<start||t>=end{return Err(decode_error(None,None));}
                    let amount=money(&row,"amount")?;
                    let zero=crate::venue::parse_venue_decimal(b"0").map_err(|e|decode_error(None,Some(&e)))?;
                    let negative=crate::venue::compare_venue_decimals(&amount,&zero).map_err(|e|decode_error(None,Some(&e)))?==std::cmp::Ordering::Less;
                    let signed=match string(&row,"direction",None)?.as_str(){"in" if !negative=>amount,"out" if negative=>amount,"out"=>crate::venue::negate_venue_decimal(&amount).map_err(|e|decode_error(None,Some(&e)))?,_=>return Err(decode_error(None,None))};
                    let record=v1::AccountLedgerRecord{account_scope:r.account_scope.clone(),native_id:string(&row,"id",None)?,native_kind:string(&row,"bizType",None)?,asset:string(&row,"currency",None)?,signed_amount:Some(signed),source_time:Some(source_time(t)),order_id:None,transfer_id:None,funding_id:None};record.validate_contract().map_err(|e|decode_error(None,Some(&e)))?;
                    if r.native_kinds.first().is_some_and(|kind|kind!=&record.native_kind){return Ok(None);}Ok(Some(record))})();
                match record{Ok(Some(row))=>records.push(row),Ok(None)=>(),Err(_)=>refused_rows.push(row_refusal(row.get().to_owned(),"ledger row has an unproved wallet, time, identity or amount"))}
            }
            Ok(ExecutionReply::GetAccountLedger(v1::GetAccountLedgerResult{outcome:Some(v1::get_account_ledger_result::Outcome::Page(v1::AccountLedgerPage{account_scope:r.account_scope.clone(),records,continuation,observed_at:observed,freshness:None,refused_rows}))}))
        }
        ExecutionCall::GetConditionalOrders(r)=>{
            let scope=scope(r.account_scope.as_ref(),call.operation())?;let instrument=r.instrument.as_ref().ok_or_else(||plan_error("conditional history requires one instrument".into(),None))?;
            super::execution::require_scope(scope,instrument).map_err(|e|plan_error(e.to_string(),None))?;
            let n=super::execution::mapping(instrument).map_err(|e|plan_error(e.to_string(),None))?;
            let kind=match r.native_kinds.as_slice(){[kind] if kind=="stop"||kind=="oco"=>kind.as_str(),_=>return Err(unsupported(call.operation(),"select exactly one conditional native kind: stop or oco"))};
            let (start,end)=window(r.start_time.as_ref(),r.end_time_exclusive.as_ref(),r.continuation.as_ref())?;
            let margin=scope.wallet==v1::WalletKind::CrossMargin as i32;
            if margin && r.page_size<10{return Err(unsupported(call.operation(),"Classic margin conditional pages require at least ten rows"));}
            let page=page_number(cursor(r.continuation.as_ref())?)?;let cap=r.page_size.min(50);
            let path=match (margin,kind){(false,"stop")=>"/api/v1/stop-order",(true,"stop")=>"/api/v3/hf/margin/stop-orders",(false,"oco")=>"/api/v3/oco/orders",_=>"/api/v3/hf/margin/oco-orders"};
            let mut parameters=vec![p("symbol",n.native_symbol.clone()),p("currentPage",page.to_string()),p("pageSize",cap.to_string())];
            if margin{parameters.push(p("tradeType","MARGIN_TRADE"));}
            if kind=="oco"{parameters.extend([p("startAt",start.to_string()),p("endAt",(end-1).to_string())]);}
            let body=super::dispatch::send_kucoin(client,authority,caller,account,&read_call(path,parameters,if kind=="stop"{8}else{2},false),None).await?;
            let raw:Fields=parse(&data(&body,None)?)?;let rows:Vec<Box<RawValue>>=parse(field(&raw,"items").map_err(|_|decode_error(None,None))?)?;
            if rows.len()>cap as usize || num(&raw,"currentPage")?!=i64::from(page){return Err(decode_error(None,None));}
            let more=num(&raw,"totalPage")?>i64::from(page);
            let continuation=if more{next(r.start_time.as_ref(),r.end_time_exclusive.as_ref(),r.query_fingerprint(),r.continuation.as_ref(),page.checked_add(1).ok_or_else(||decode_error(None,None))?.to_string())?}else{None};
            let mut records=Vec::new();let mut refused_rows=Vec::new();for row in rows{
                let record=(||{let row:Fields=parse(&row)?;if string(&row,"symbol",None)?!=n.native_symbol{return Err(decode_error(None,None));}
                    let parent_client_conditional_id=row.get("clientOid").map(|id|parse::<Option<String>>(id)).transpose()?.flatten();
                    if let Some(namespace)=r.context.as_ref().and_then(|c|c.namespace.as_deref()){
                        let client_id=parent_client_conditional_id.as_deref().ok_or_else(||decode_error(None,None))?;
                        let owner=namespaces.owner(account.venue,client_id);
                        if namespace!=owner{return Ok(None);}
                    }
                    let t=num(&row,if kind=="oco"{"orderTime"}else{"createdAt"})?;
                    if t<start||t>=end{return Ok(None);}
                    let record=v1::ConditionalOrderRecord{parent_client_conditional_id:parent_client_conditional_id.filter(|id|!id.is_empty()),selector:Some(v1::ConditionalOrderSelector{kind:None,account_scope:r.account_scope.clone(),instrument:r.instrument.clone(),id:Some(v1::conditional_order_selector::Id::NativeConditionalId(string(&row,if kind=="oco"{"orderId"}else{"id"},None)?))}),specification:None,native_status:Some(string(&row,"status",None)?),child_orders:Vec::new(),observed_at:observed.clone(),source_time:Some(source_time(t))};record.validate_contract().map_err(|e|decode_error(None,Some(&e)))?;Ok(Some(record))})();
                match record{Ok(Some(row))=>records.push(row),Ok(None)=>(),Err(_)=>refused_rows.push(row_refusal(row.get().to_owned(),"conditional row lacks its exact native identity, status or time"))}
            }
            Ok(ExecutionReply::GetConditionalOrders(v1::GetConditionalOrdersResult{outcome:Some(v1::get_conditional_orders_result::Outcome::Page(v1::ConditionalOrderPage{account_scope:r.account_scope.clone(),records,continuation,observed_at:observed,freshness:None,refused_rows}))}))
        }
        ExecutionCall::GetTransferLimits(r)=>{
            if ![v1::WalletKind::Spot as i32,v1::WalletKind::CrossMargin as i32,v1::WalletKind::Funding as i32].contains(&r.source_wallet)||![v1::WalletKind::Spot as i32,v1::WalletKind::CrossMargin as i32,v1::WalletKind::Funding as i32].contains(&r.destination_wallet){return Err(unsupported(call.operation(),"transfer limits are confined to admitted Classic same-account wallets"));}
            let wallet=match r.source_wallet{w if w==v1::WalletKind::Spot as i32=>"TRADE",w if w==v1::WalletKind::CrossMargin as i32=>"MARGIN_V2",_=>"MAIN"};
            let body=super::dispatch::send_kucoin(client,authority,caller,account,&read_call("/api/v1/accounts/transferable",vec![p("currency",&r.asset),p("type",wallet)],20,true),None).await?;
            let row:Fields=parse(&data(&body,None)?)?;if string(&row,"currency",None)?!=r.asset{return Err(decode_error(None,None));}
            Ok(ExecutionReply::GetTransferLimits(v1::GetTransferLimitsResult{outcome:Some(v1::get_transfer_limits_result::Outcome::Limits(v1::TransferLimits{account:r.account.clone(),source_wallet:r.source_wallet,destination_wallet:r.destination_wallet,asset:r.asset.clone(),minimum:None,maximum:None,available:Some(money(&row,"transferable")?),observed_at:observed}))}))
        }
        ExecutionCall::GetApiKeyInformation(r)=>{
            if r.credential_generation.is_some(){return Err(unsupported(call.operation(),"Classic key information serves only the active key; explicit credential-generation selection is unavailable"));}
            let body=super::dispatch::send_kucoin(client,authority,caller,account,&KucoinExecutionCodec::api_key_information(),None).await?;
            let statement=super::KucoinExecutionResponseDecoder::decode_key_statement(&body).map_err(|e|decode_error(None,Some(&e)))?;
            let permissions=statement.permissions.into_iter().map(|native|{let permission=match native.as_str(){"General"=>v1::ApiKeyPermission::Read,"Spot"=>v1::ApiKeyPermission::SpotTrade,"Margin"=>v1::ApiKeyPermission::MarginTrade,"Futures"=>v1::ApiKeyPermission::FuturesTrade,"Transfer"=>v1::ApiKeyPermission::Transfer,"Withdrawal"=>v1::ApiKeyPermission::Withdraw,_=>return Err(unsupported(call.operation(),"key states a native permission outside the admitted permission enum"))};Ok(v1::ApiKeyPermissionObservation{permission:permission as i32,enabled:true,native_permission:Some(native)})}).collect::<Result<Vec<_>,DispatchFailure>>()?;
            Ok(ExecutionReply::GetApiKeyInformation(v1::GetApiKeyInformationResult{outcome:Some(v1::get_api_key_information_result::Outcome::Information(v1::ApiKeyInformation{account:r.account.clone(),permissions,native_status:None,expires_at:None,observed_at:observed,native_key_id:None}))}))
        }
        ExecutionCall::GetSubAccounts(r)=>{
            let cap=r.page_size.min(100);let page=page_number(r.continuation.as_ref().map(|c|String::from_utf8(c.native_cursor.clone()).map_err(|e|plan_error(e.to_string(),None))).transpose()?)?;
            let body=super::dispatch::send_kucoin(client,authority,caller,account,&read_call("/api/v2/sub/user",vec![p("currentPage",page.to_string()),p("pageSize",cap.to_string())],20,true),None).await?;
            let raw:Fields=parse(&data(&body,None)?)?;let rows:Vec<Fields>=parse(field(&raw,"items").map_err(|_|decode_error(None,None))?)?;
            if rows.len()>cap as usize||num(&raw,"currentPage")?!=i64::from(page){return Err(decode_error(None,None));}
            let continuation=if num(&raw,"totalPage")?>i64::from(page){Some(v1::SubAccountContinuation{native_cursor:page.checked_add(1).ok_or_else(||decode_error(None,None))?.to_string().into_bytes(),query_fingerprint_sha256:r.query_fingerprint()})}else{None};
            let mut records=Vec::new();for row in rows{records.push(v1::SubAccountRecord{account:Some(v1::AccountIdentity{venue:v1::ExiVenue::Kucoin as i32,account_uid:string(&row,"uid",None)?}),native_status:Some(string(&row,"status",None)?),created_at:Some(source_time(num(&row,"createdAt")?))});}
            Ok(ExecutionReply::GetSubAccounts(v1::GetSubAccountsResult{outcome:Some(v1::get_sub_accounts_result::Outcome::Page(v1::SubAccountPage{master_account:r.master_account.clone(),records,continuation,observed_at:observed}))}))
        }
        ExecutionCall::GetBorrowInterest(_)=>Err(unsupported(call.operation(),"Classic interest history states interestAmount and dayRatio but no principal; GetBorrowInterest requires principal")),
        ExecutionCall::GetTransferHistory(_)=>Err(unsupported(call.operation(),"Classic wallet ledgers do not document a directional same-account transfer ID pairing; use exact ledger facts without inventing a TransferRecord")),
        _=>Err(unsupported(call.operation(),"private endpoint is excluded or has no admitted native mapping"))
    }
}
