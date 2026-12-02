use super::execution::{failed, Execution};
use super::protocol::{self as p, Error};
use super::rest::Plan;
use crate::venue::language::{CallScope, DispatchFailure, ExecutionReply};
use crate::venue::RawObject;
use exi_contract::v1;

pub fn key_permissions(row: &RawObject) -> Result<Vec<v1::ApiKeyPermissionObservation>, Error> {
    let mut result = Vec::new();
    for permission in p::optional::<Vec<RawObject>>(row, "perms")?.unwrap_or_default() {
        let name = p::text(&permission, "name")?;
        let read_only = p::read::<bool>(&permission, "read_only")?;
        if name == "account" {
            result.push(v1::ApiKeyPermissionObservation {
                permission: v1::ApiKeyPermission::Read as i32,
                enabled: true,
                native_permission: Some(name.clone()),
            });
        }
        let write = match name.as_str() {
            "spot" => Some(v1::ApiKeyPermission::SpotTrade),
            "futures" => Some(v1::ApiKeyPermission::FuturesTrade),
            "margin" => Some(v1::ApiKeyPermission::MarginTrade),
            "wallet" => Some(v1::ApiKeyPermission::Transfer),
            _ => None,
        };
        if let Some(write) = write {
            result.push(v1::ApiKeyPermissionObservation {
                permission: write as i32,
                enabled: !read_only,
                native_permission: Some(name),
            });
        }
    }
    Ok(result)
}
impl Execution {
    pub(super) async fn key_information(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        request: &v1::GetApiKeyInformationRequest,
    ) -> Result<ExecutionReply, DispatchFailure> {
        let failed = failed(v1::ExecutionOperation::ApiKeyInformation);
        let row: RawObject = p::decode(
            &self
                .client
                .send(
                    caller,
                    account,
                    &Plan::get(v1::MarketType::Spot, "/api/v4/account/main_keys"),
                    None,
                )
                .await?,
        )
        .map_err(|e| failed(e, None))?;
        let information = v1::ApiKeyInformation {
            account: request.account.clone(),
            permissions: key_permissions(&row).map_err(|e| failed(e, None))?,
            native_status: row
                .get("state")
                .map(|_| p::text(&row, "state"))
                .transpose()
                .map_err(|e| failed(e, None))?,
            expires_at: None,
            observed_at: Some(p::observed()),
            native_key_id: None,
        };
        Ok(ExecutionReply::GetApiKeyInformation(
            v1::GetApiKeyInformationResult {
                outcome: Some(v1::get_api_key_information_result::Outcome::Information(
                    information,
                )),
            },
        ))
    }
    pub(super) async fn sub_accounts(
        &self,
        caller: CallScope<'_>,
        account: &v1::AccountIdentity,
        request: &v1::GetSubAccountsRequest,
    ) -> Result<ExecutionReply, DispatchFailure> {
        let failed = failed(v1::ExecutionOperation::SubAccounts);
        let mut plan = Plan::get(v1::MarketType::Spot, "/api/v4/sub_accounts");
        plan.query.push(("type".to_owned(), "0".to_owned()));
        let rows: Vec<RawObject> =
            p::decode(&self.client.send(caller, account, &plan, None).await?)
                .map_err(|e| failed(e, None))?;
        // The venue returns its whole inventory. Continue by the last stated UID, without a list cap.
        let after = request
            .continuation
            .as_ref()
            .map(|c| {
                std::str::from_utf8(&c.native_cursor)
                    .map_err(|_| failed(Error::Field("sub-account UID cursor"), None))
            })
            .transpose()?
            .unwrap_or("");
        let mut records = rows
            .iter()
            .map(|row| {
                Ok(v1::SubAccountRecord {
                    account: Some(v1::AccountIdentity {
                        venue: account.venue,
                        account_uid: p::text(row, "user_id")?,
                    }),
                    native_status: row
                        .get("state")
                        .map(|_| p::text(row, "state"))
                        .transpose()?,
                    created_at: row
                        .get("create_time")
                        .map(|_| p::time(row, "create_time", 9))
                        .transpose()?,
                })
            })
            .collect::<Result<Vec<_>, Error>>()
            .map_err(|e| failed(e, None))?;
        records.sort_by(|a, b| {
            a.account
                .as_ref()
                .expect("UID")
                .account_uid
                .cmp(&b.account.as_ref().expect("UID").account_uid)
        });
        let mut remaining = records
            .into_iter()
            .filter(|r| r.account.as_ref().expect("UID").account_uid.as_str() > after);
        let records: Vec<_> = remaining
            .by_ref()
            .take(request.page_size as usize)
            .collect();
        let continuation = remaining.next().map(|_| v1::SubAccountContinuation {
            native_cursor: records
                .last()
                .expect("a full inventory page")
                .account
                .as_ref()
                .expect("UID")
                .account_uid
                .as_bytes()
                .to_vec(),
            query_fingerprint_sha256: request.query_fingerprint(),
        });
        Ok(ExecutionReply::GetSubAccounts(v1::GetSubAccountsResult {
            outcome: Some(v1::get_sub_accounts_result::Outcome::Page(
                v1::SubAccountPage {
                    master_account: request.master_account.clone(),
                    records,
                    continuation,
                    observed_at: Some(p::observed()),
                },
            )),
        }))
    }
}
