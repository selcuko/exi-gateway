use crate::catalog::CatalogRegistryError;
use crate::execution::{ExecutionCall, ExecutionReply};
use crate::measurements::Measurements;
use crate::transport_fact_stream::{
    transport_fact_stream, ConsumerStreamGuard, TrackedStream, TransportFactStream,
};
use crate::{
    AdministrationRuntime, BoundPrivateService, CatalogDemandRefresh, CatalogRegistry,
    DemandManager, ExecutionRuntime, ExiClient, HistoricalKlineService,
    HistoricalKlineServiceError, MarketStreamHub, PublicSupplementCache,
};
use exi_contract::v1;
use exi_contract::{ContractValidationError, ValidateContract};
use exi_venues::TransportFacts;
use std::future::Future;
use std::num::NonZeroU32;
use std::pin::Pin;
use std::sync::Arc;
use thiserror::Error;
use tokio::time::Instant;
use tokio_stream::wrappers::ReceiverStream;
use tokio_stream::{Stream, StreamExt};
use tonic::service::InterceptorLayer;
use tonic::{Request, Response, Status};

use crate::CredentialAuthority;

const CLIENT_ID_METADATA: &str = "x-exi-client-id";
const GRPC_TIMEOUT_METADATA: &str = "grpc-timeout";
const EXI_ERROR_BASE: u32 = 7_460;

pub type PrivateItemStream =
    Pin<Box<dyn Stream<Item = Result<v1::PrivateStreamItem, Status>> + Send + 'static>>;

#[derive(Clone)]
pub struct ExiGrpcHandlers {
    identity: v1::BuildIdentity,
    catalog_registry: Arc<CatalogRegistry>,
    supplement_cache: Arc<PublicSupplementCache>,
    execution: Arc<ExecutionRuntime>,
    administration: Arc<AdministrationRuntime>,
    market_demand: Option<Arc<DemandManager>>,
    market_hub: Option<Arc<MarketStreamHub>>,
    books: Option<Arc<crate::book::BookRuntime>>,
    historical_klines: Option<Arc<HistoricalKlineService>>,
    catalog_refresh: Option<CatalogDemandRefresh>,
    transport_facts: Arc<TransportFacts>,
    producer: v1::ProducerIdentity,
    credentials: Option<Arc<CredentialAuthority>>,
    measurements: Arc<Measurements>,
    predecessor: Option<Arc<crate::rollout_handshake::Predecessor>>,
}

impl ExiGrpcHandlers {
    #[must_use]
    pub fn new(
        identity: v1::BuildIdentity,
        catalog_registry: Arc<CatalogRegistry>,
        supplement_cache: Arc<PublicSupplementCache>,
        transport_facts: Arc<TransportFacts>,
        producer: v1::ProducerIdentity,
    ) -> Self {
        Self {
            identity,
            catalog_registry,
            supplement_cache,
            transport_facts,
            producer,
            execution: Arc::new(ExecutionRuntime::disabled()),
            administration: Arc::new(AdministrationRuntime::disabled()),
            market_demand: None,
            market_hub: None,
            books: None,
            historical_klines: None,
            catalog_refresh: None,
            credentials: None,
            measurements: Arc::new(Measurements::default()),
            predecessor: None,
        }
    }

    /// A successor relays its predecessor's feeds until the predecessor ends.
    #[must_use]
    pub fn with_predecessor(
        mut self,
        predecessor: Option<Arc<crate::rollout_handshake::Predecessor>>,
    ) -> Self {
        self.predecessor = predecessor;
        self
    }

    /// The consumer-side counts `/metrics` renders.
    #[must_use]
    pub fn measurements(&self) -> Arc<Measurements> {
        Arc::clone(&self.measurements)
    }

    #[must_use]
    pub fn with_credentials(mut self, credentials: Arc<CredentialAuthority>) -> Self {
        self.credentials = Some(credentials);
        self
    }

    // tonic's Status is unboxed (176 bytes).
    #[allow(clippy::result_large_err)]
    fn credentials(&self) -> Result<&CredentialAuthority, Status> {
        self.credentials
            .as_deref()
            .ok_or_else(|| Status::unavailable("this EXI instance manages no venue keys"))
    }

    fn consumer_stream(
        &self,
        client: &ExiClient,
        fact: v1::ConsumerStreamFact,
    ) -> ConsumerStreamGuard {
        ConsumerStreamGuard::open(
            Arc::clone(&self.transport_facts),
            Arc::clone(&self.measurements),
            v1::ConsumerStreamFact {
                client_id: client.client_id().to_owned(),
                ..fact
            },
        )
    }

    #[must_use]
    pub fn with_execution(mut self, execution: Arc<ExecutionRuntime>) -> Self {
        self.execution = execution;
        self
    }

    #[must_use]
    pub fn with_administration(mut self, administration: Arc<AdministrationRuntime>) -> Self {
        self.administration = administration;
        self
    }

    #[must_use]
    pub fn with_market_data(
        mut self,
        demand: Arc<DemandManager>,
        hub: Arc<MarketStreamHub>,
    ) -> Self {
        self.market_demand = Some(demand);
        self.market_hub = Some(hub);
        self
    }

    pub(crate) fn with_books(mut self, books: Arc<crate::book::BookRuntime>) -> Self {
        self.books = Some(books);
        self
    }

    #[must_use]
    pub fn with_public_catalog(mut self, historical_klines: Arc<HistoricalKlineService>) -> Self {
        self.historical_klines = Some(historical_klines);
        self
    }

    #[must_use]
    pub fn with_catalog_refresh(mut self, catalog_refresh: CatalogDemandRefresh) -> Self {
        self.catalog_refresh = Some(catalog_refresh);
        self
    }
}

#[tonic::async_trait]
impl v1::discovery_service_server::DiscoveryService for ExiGrpcHandlers {
    async fn get_identity(
        &self,
        request: Request<v1::IdentityRequest>,
    ) -> Result<Response<v1::IdentityResponse>, Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        validated_response(v1::IdentityResponse {
            identity: Some(self.identity.clone()),
        })
    }
}

#[tonic::async_trait]
impl v1::administration_service_server::AdministrationService for ExiGrpcHandlers {
    type StreamTransportFactsStream = TransportFactStream;

    async fn stream_transport_facts(
        &self,
        request: Request<v1::StreamTransportFactsRequest>,
    ) -> Result<Response<Self::StreamTransportFactsStream>, Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        let client = exi_client(&request);
        tracing::info!(
            client_id = client.client_id(),
            "EXI transport-fact stream opened"
        );
        Ok(Response::new(transport_fact_stream(
            &self.transport_facts,
            &self.producer,
        )?))
    }

    async fn get_credentials(
        &self,
        request: Request<v1::GetCredentialsRequest>,
    ) -> Result<Response<v1::GetCredentialsResult>, Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        validated_response(self.credentials()?.overview().await)
    }

    async fn validate_credential(
        &self,
        request: Request<v1::ValidateCredentialRequest>,
    ) -> Result<Response<v1::ValidateCredentialResult>, Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        let client = exi_client(&request);
        let credential = request
            .get_ref()
            .credential
            .as_ref()
            .expect("validated request carries a credential");
        validated_response(
            self.credentials()?
                .validate(client.client_id(), credential)
                .await,
        )
    }

    async fn apply_credential(
        &self,
        request: Request<v1::ApplyCredentialRequest>,
    ) -> Result<Response<v1::ApplyCredentialResult>, Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        let client = exi_client(&request);
        let credential = request
            .get_ref()
            .credential
            .as_ref()
            .expect("validated request carries a credential");
        validated_response(
            self.credentials()?
                .apply(client.client_id(), credential)
                .await,
        )
    }

    async fn retire_credential(
        &self,
        request: Request<v1::RetireCredentialRequest>,
    ) -> Result<Response<v1::RetireCredentialResult>, Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        validated_response(self.credentials()?.retire(request.get_ref()).await)
    }

    async fn get_okx_account_configuration(
        &self,
        request: Request<v1::GetOkxAccountConfigurationRequest>,
    ) -> Result<Response<v1::GetOkxAccountConfigurationResult>, Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        let client = exi_client(&request);
        if let Some(problem) = self.execution.waiting() {
            return validated_response(v1::GetOkxAccountConfigurationResult {
                outcome: Some(v1::get_okx_account_configuration_result::Outcome::Failure(
                    crate::execution::retryable_failure(problem),
                )),
            });
        }
        validated_response(
            self.administration
                .get_configuration(client.client_id(), request.get_ref())
                .await,
        )
    }

    async fn get_api_key_information(
        &self,
        request: Request<v1::GetApiKeyInformationRequest>,
    ) -> Result<Response<v1::GetApiKeyInformationResult>, Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        let client = exi_client(&request);
        let reply = self
            .execution
            .execute(
                &client,
                ExecutionCall::GetApiKeyInformation(request.into_inner()),
            )
            .await
            .map_err(execution_status)?;
        let ExecutionReply::GetApiKeyInformation(response) = reply else {
            return Err(Status::internal("EXI administration reply type mismatch"));
        };
        validated_response(response)
    }

    async fn get_sub_accounts(
        &self,
        request: Request<v1::GetSubAccountsRequest>,
    ) -> Result<Response<v1::GetSubAccountsResult>, Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        let client = exi_client(&request);
        let reply = self
            .execution
            .execute(&client, ExecutionCall::GetSubAccounts(request.into_inner()))
            .await
            .map_err(execution_status)?;
        let ExecutionReply::GetSubAccounts(response) = reply else {
            return Err(Status::internal("EXI administration reply type mismatch"));
        };
        validated_response(response)
    }

    async fn get_account_configuration(
        &self,
        request: Request<v1::GetAccountConfigurationRequest>,
    ) -> Result<Response<v1::GetAccountConfigurationResult>, Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        let client = exi_client(&request);
        if let Some(problem) = self.execution.waiting() {
            return validated_response(v1::GetAccountConfigurationResult {
                outcome: Some(v1::get_account_configuration_result::Outcome::Failure(
                    crate::execution::retryable_failure(problem),
                )),
            });
        }
        validated_response(
            self.administration
                .read_account_configuration(client.client_id(), request.get_ref())
                .await,
        )
    }

    async fn apply_account_configuration(
        &self,
        request: Request<v1::ApplyAccountConfigurationRequest>,
    ) -> Result<Response<v1::ApplyAccountConfigurationResult>, Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        let client = exi_client(&request);
        if let Some(problem) = self.execution.waiting() {
            return validated_response(v1::ApplyAccountConfigurationResult {
                outcome: Some(v1::apply_account_configuration_result::Outcome::Failure(
                    crate::execution::retryable_failure(problem),
                )),
            });
        }
        validated_response(
            self.administration
                .apply_account_configuration(client.client_id(), request.get_ref())
                .await,
        )
    }

    async fn apply_okx_account_configuration(
        &self,
        request: Request<v1::ApplyOkxAccountConfigurationRequest>,
    ) -> Result<Response<v1::ApplyOkxAccountConfigurationResult>, Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        let client = exi_client(&request);
        if let Some(problem) = self.execution.waiting() {
            return validated_response(v1::ApplyOkxAccountConfigurationResult {
                outcome: Some(
                    v1::apply_okx_account_configuration_result::Outcome::Failure(
                        crate::execution::retryable_failure(problem),
                    ),
                ),
            });
        }
        validated_response(
            self.administration
                .apply_configuration(client.client_id(), request.get_ref())
                .await,
        )
    }
}

// Error id `EXI_ERROR_BASE + 30` is retired with the registry projection and is
// never reassigned: a consumer may still hold it from a recorded terminal
// problem, and a deleted wire identity never changes meaning.

macro_rules! impl_execution_service {
    ($(($method:ident, $request:ty, $response:ty, $call:ident, $reply:ident)),+ $(,)?) => {
        #[tonic::async_trait]
        impl v1::execution_service_server::ExecutionService for ExiGrpcHandlers {
            type StreamPrivateEventsStream = PrivateItemStream;
            type GetFillsWindowStream = Pin<Box<dyn Stream<Item = Result<v1::FillsWindowItem, Status>> + Send + 'static>>;
            type GetFundingIncomeStream = Pin<Box<dyn Stream<Item = Result<v1::FundingIncomeItem, Status>> + Send + 'static>>;

            async fn get_margin_terms(
                &self,
                request: Request<v1::GetMarginTermsRequest>,
            ) -> Result<Response<v1::GetMarginTermsResult>, Status> {
                use exi_venues::venue::adapter::MarginTermsSource;
                use v1::get_margin_terms_result::Outcome;

                request.get_ref().validate_contract().map_err(invalid_contract_status)?;
                let instrument = request.get_ref().instrument.as_ref().expect("validated instrument");
                let venue = v1::ExiVenue::try_from(instrument.venue).expect("validated venue");
                let Some(adapter) = exi_venues::venue_registry::venue(venue) else {
                    return validated_response(v1::GetMarginTermsResult {
                        outcome: Some(Outcome::Problem(
                            exi_venues::venue::language::unsupported_problem(
                                "margin terms are not declared for this venue",
                            ),
                        )),
                    });
                };
                let Some(declaration) = adapter.margin_terms() else {
                    return validated_response(v1::GetMarginTermsResult {
                        outcome: Some(Outcome::Problem(
                            exi_venues::venue::language::unsupported_problem(
                                "margin terms are not declared for this venue",
                            ),
                        )),
                    });
                };
                let (metadata, extensions, request) = request.into_parts();
                let outcome = match declaration.source {
                    MarginTermsSource::AccountLeverageBrackets => {
                        if request.account_scope.is_none() {
                            return validated_response(v1::GetMarginTermsResult {
                                outcome: Some(Outcome::Problem(
                                    exi_venues::venue::language::invalid_problem(
                                        "get_margin_terms_request.account_scope is required by this venue",
                                    ),
                                )),
                            });
                        }
                        let response = self.get_leverage_brackets(Request::from_parts(
                            metadata,
                            extensions,
                            v1::GetLeverageBracketsRequest {
                                context: request.context,
                                account_scope: request.account_scope,
                                instrument: request.instrument,
                            },
                        )).await?.into_inner();
                        match response.outcome.expect("validated bracket result has an outcome") {
                            v1::get_leverage_brackets_result::Outcome::Snapshot(snapshot) => {
                                Outcome::Terms(Box::new(v1::MarginTerms {
                                    table: snapshot.table,
                                    notional_coefficient: snapshot.notional_coefficient,
                                    account_scope: snapshot.account_scope,
                                    method: Some(declaration.method),
                                    standard_margin_formula: None,
                                    account_margin_model: None,
                                }))
                            }
                            v1::get_leverage_brackets_result::Outcome::Failure(failure) => {
                                Outcome::Problem(exi_venues::venue::dispatch::private_failure_problem(*failure))
                            }
                        }
                    }
                    MarginTermsSource::PublicRiskTiers => {
                        let response = v1::catalog_service_server::CatalogService::get_risk_tiers(
                            self,
                            Request::from_parts(metadata, extensions, v1::GetRiskTiersRequest {
                                instrument: request.instrument,
                                demand_class: v1::DemandClass::Trading as i32,
                            }),
                        ).await?.into_inner();
                        match response.outcome.expect("validated risk-tier result has an outcome") {
                            v1::get_risk_tiers_result::Outcome::Table(table) => {
                                Outcome::Terms(Box::new(v1::MarginTerms {
                                    table: Some(table),
                                    notional_coefficient: None,
                                    account_scope: None,
                                    method: Some(declaration.method),
                                    standard_margin_formula: None,
                                    account_margin_model: None,
                                }))
                            }
                            v1::get_risk_tiers_result::Outcome::Problem(problem) => Outcome::Problem(problem),
                        }
                    }
                    MarginTermsSource::AccountStandardMarginFormula => {
                        if request.account_scope.is_none() {
                            return validated_response(v1::GetMarginTermsResult {
                                outcome: Some(Outcome::Problem(
                                    exi_venues::venue::language::invalid_problem(
                                        "get_margin_terms_request.account_scope is required by this venue",
                                    ),
                                )),
                            });
                        }
                        let requested_instrument = request
                            .instrument
                            .expect("validated margin terms request has an instrument");
                        let response = self.get_derivatives_configuration(Request::from_parts(
                            metadata,
                            extensions,
                            v1::GetDerivativesConfigurationRequest {
                                context: request.context,
                                account_scope: request.account_scope,
                                instrument: None,
                            },
                        )).await?.into_inner();
                        resolve_standard_margin_terms(
                            adapter,
                            declaration.method,
                            &requested_instrument,
                            response,
                        )
                    }
                };
                validated_response(v1::GetMarginTermsResult { outcome: Some(outcome) })
            }

            async fn register_namespace(
                &self,
                request: Request<v1::RegisterNamespaceRequest>,
            ) -> Result<Response<v1::RegisterNamespaceResult>, Status> {
                request.get_ref().validate_contract().map_err(invalid_contract_status)?;
                validated_response(self.execution.register_namespace(request.get_ref()).await)
            }

            async fn remove_namespace_prefix(
                &self,
                request: Request<v1::RemoveNamespacePrefixRequest>,
            ) -> Result<Response<v1::RemoveNamespacePrefixResult>, Status> {
                request.get_ref().validate_contract().map_err(invalid_contract_status)?;
                validated_response(self.execution.remove_namespace_prefix(request.get_ref()).await)
            }

            async fn get_execution_constraints(
                &self,
                request: Request<v1::GetExecutionConstraintsRequest>,
            ) -> Result<Response<v1::GetExecutionConstraintsResult>, Status> {
                request.get_ref().validate_contract().map_err(invalid_contract_status)?;
                let client = exi_client(&request);
                validated_response(
                    self.execution
                        .get_execution_constraints(&client, request.into_inner())
                        .await
                        .map_err(execution_status)?,
                )
            }

            $(
                async fn $method(
                    &self,
                    request: Request<$request>,
                ) -> Result<Response<$response>, Status> {
                    request.get_ref().validate_contract().map_err(invalid_contract_status)?;
                    let client = exi_client(&request);
                    let reply = self
                        .execution
                        .execute(&client, ExecutionCall::$call(request.into_inner()))
                        .await
                        .map_err(execution_status)?;
                    let ExecutionReply::$reply(response) = reply else {
                        return Err(Status::internal("EXI execution reply type mismatch"));
                    };
                    validated_response(response)
                }
            )+

            async fn get_fills_window(
                &self,
                request: Request<v1::GetFillsWindowRequest>,
            ) -> Result<Response<Self::GetFillsWindowStream>, Status> {
                request.get_ref().validate_contract().map_err(invalid_contract_status)?;
                let client = exi_client(&request);
                let request = request.into_inner();
                let execution = Arc::clone(&self.execution);
                let (sender, receiver) = tokio::sync::mpsc::channel(1);
                // The stream outlives the server span; its venue reads stay in the trace.
                tokio::spawn(tracing::Instrument::in_current_span(async move {
                    let terminal = match execution.get_fills_window(&client, request, &sender).await {
                        Ok(item) => item,
                        Err(error) => v1::FillsWindowItem {
                            item: Some(v1::fills_window_item::Item::Failure(
                                crate::execution::retryable_failure(crate::execution::dependency_problem(&error.to_string()))
                            )),
                        },
                    };
                    let _ = sender.send(terminal).await;
                }));
                Ok(Response::new(Box::pin(ReceiverStream::new(receiver).map(Ok))))
            }

            async fn get_funding_income(
                &self,
                request: Request<v1::GetFundingIncomeRequest>,
            ) -> Result<Response<Self::GetFundingIncomeStream>, Status> {
                request.get_ref().validate_contract().map_err(invalid_contract_status)?;
                let client = exi_client(&request);
                let request = request.into_inner();
                let execution = Arc::clone(&self.execution);
                let (sender, receiver) = tokio::sync::mpsc::channel(1);
                // The stream outlives the server span; its venue reads stay in the trace.
                tokio::spawn(tracing::Instrument::in_current_span(async move {
                    let terminal = match execution.get_funding_income(&client, request, &sender).await {
                        Ok(item) => item,
                        Err(error) => v1::FundingIncomeItem {
                            item: Some(v1::funding_income_item::Item::Failure(
                                crate::execution::retryable_failure(crate::execution::dependency_problem(&error.to_string()))
                            )),
                        },
                    };
                    let _ = sender.send(terminal).await;
                }));
                Ok(Response::new(Box::pin(ReceiverStream::new(receiver).map(Ok))))
            }

            async fn stream_private_events(
                &self,
                request: Request<v1::SubscribePrivateStreamRequest>,
            ) -> Result<Response<Self::StreamPrivateEventsStream>, Status> {
                request.get_ref().validate_contract().map_err(invalid_contract_status)?;
                let client = exi_client(&request);
                let request = request.into_inner();
                let fact = v1::ConsumerStreamFact {
                    kind: v1::ConsumerStreamKind::PrivateEvents as i32,
                    account: request.account.clone(),
                    private_scopes: request.scopes.clone(),
                    ..v1::ConsumerStreamFact::default()
                };
                let measurements = Arc::clone(&self.measurements);
                let lagging_client = client.client_id().to_owned();
                let fell_behind = Box::new(move || {
                    measurements.stream_fell_behind(&lagging_client, v1::ConsumerStreamKind::PrivateEvents)
                });
                let receiver = self
                    .execution
                    .subscribe_private(&client, request, fell_behind)
                    .await
                    .map_err(execution_status)?;
                let guard = self.consumer_stream(&client, fact);
                Ok(Response::new(Box::pin(TrackedStream::new(
                    ReceiverStream::new(receiver).map(Ok),
                    guard,
                ))))
            }
        }
    };
}

impl_execution_service!(
    (
        place_batch_orders,
        v1::PlaceBatchOrdersRequest,
        v1::PlaceBatchOrdersResult,
        PlaceBatchOrders,
        PlaceBatchOrders
    ),
    (
        cancel_batch_orders,
        v1::CancelBatchOrdersRequest,
        v1::CancelBatchOrdersResult,
        CancelBatchOrders,
        CancelBatchOrders
    ),
    (
        edit_batch_orders,
        v1::EditBatchOrdersRequest,
        v1::EditBatchOrdersResult,
        EditBatchOrders,
        EditBatchOrders
    ),
    (
        place_conditional_order,
        v1::PlaceConditionalOrderRequest,
        v1::PlaceConditionalOrderResult,
        PlaceConditionalOrder,
        PlaceConditionalOrder
    ),
    (
        edit_conditional_order,
        v1::EditConditionalOrderRequest,
        v1::EditConditionalOrderResult,
        EditConditionalOrder,
        EditConditionalOrder
    ),
    (
        cancel_conditional_order,
        v1::CancelConditionalOrderRequest,
        v1::CancelConditionalOrderResult,
        CancelConditionalOrder,
        CancelConditionalOrder
    ),
    (
        get_conditional_orders,
        v1::GetConditionalOrdersRequest,
        v1::GetConditionalOrdersResult,
        GetConditionalOrders,
        GetConditionalOrders
    ),
    (
        get_order_history,
        v1::GetOrderHistoryRequest,
        v1::GetOrderHistoryResult,
        GetOrderHistory,
        GetOrderHistory
    ),
    (
        get_position_history,
        v1::GetPositionHistoryRequest,
        v1::GetPositionHistoryResult,
        GetPositionHistory,
        GetPositionHistory
    ),
    (
        get_account_ledger,
        v1::GetAccountLedgerRequest,
        v1::GetAccountLedgerResult,
        GetAccountLedger,
        GetAccountLedger
    ),
    (
        get_transfer_history,
        v1::GetTransferHistoryRequest,
        v1::GetTransferHistoryResult,
        GetTransferHistory,
        GetTransferHistory
    ),
    (
        get_transfer_limits,
        v1::GetTransferLimitsRequest,
        v1::GetTransferLimitsResult,
        GetTransferLimits,
        GetTransferLimits
    ),
    (
        place_order,
        v1::PlaceOrderRequest,
        v1::PlaceOrderResult,
        PlaceOrder,
        PlaceOrder
    ),
    (
        cancel_order,
        v1::CancelOrderRequest,
        v1::CancelOrderResult,
        CancelOrder,
        CancelOrder
    ),
    (
        edit_order,
        v1::EditOrderRequest,
        v1::EditOrderResult,
        EditOrder,
        EditOrder
    ),
    (
        get_derivatives_configuration,
        v1::GetDerivativesConfigurationRequest,
        v1::DerivativesConfigurationResult,
        GetDerivativesConfiguration,
        GetDerivativesConfiguration
    ),
    (
        set_leverage,
        v1::SetLeverageRequest,
        v1::DerivativesConfigurationResult,
        SetLeverage,
        SetLeverage
    ),
    (
        set_margin_model,
        v1::SetMarginModelRequest,
        v1::DerivativesConfigurationResult,
        SetMarginModel,
        SetMarginModel
    ),
    (
        cancel_all_orders,
        v1::CancelAllOrdersRequest,
        v1::CancelAllOrdersResult,
        CancelAllOrders,
        CancelAllOrders
    ),
    (
        cancel_replace_order,
        v1::CancelReplaceOrderRequest,
        v1::CancelReplaceOrderResult,
        CancelReplaceOrder,
        CancelReplaceOrder
    ),
    (
        get_order,
        v1::GetOrderRequest,
        v1::GetOrderResult,
        GetOrder,
        GetOrder
    ),
    (
        get_open_orders,
        v1::GetOpenOrdersRequest,
        v1::GetOpenOrdersResult,
        GetOpenOrders,
        GetOpenOrders
    ),
    (
        get_account_snapshot,
        v1::GetAccountSnapshotRequest,
        v1::GetAccountSnapshotResult,
        GetAccountSnapshot,
        GetAccountSnapshot
    ),
    (
        get_balances,
        v1::GetBalancesRequest,
        v1::GetBalancesResult,
        GetBalances,
        GetBalances
    ),
    (
        get_positions,
        v1::GetPositionsRequest,
        v1::GetPositionsResult,
        GetPositions,
        GetPositions
    ),
    (
        get_fills,
        v1::GetFillsRequest,
        v1::GetFillsResult,
        GetFills,
        GetFills
    ),
    (
        get_fee_rates,
        v1::GetFeeRatesRequest,
        v1::GetFeeRatesResult,
        GetFeeRates,
        GetFeeRates
    ),
    (
        get_leverage_brackets,
        v1::GetLeverageBracketsRequest,
        v1::GetLeverageBracketsResult,
        GetLeverageBrackets,
        GetLeverageBrackets
    ),
    (
        transfer,
        v1::TransferRequest,
        v1::TransferResult,
        Transfer,
        Transfer
    ),
    (
        get_transfer,
        v1::GetTransferRequest,
        v1::GetTransferResult,
        GetTransfer,
        GetTransfer
    ),
    (
        get_external_transfers,
        v1::GetExternalTransfersRequest,
        v1::GetExternalTransfersResult,
        GetExternalTransfers,
        GetExternalTransfers
    ),
    (
        mutate_loan,
        v1::LoanMutationRequest,
        v1::LoanMutationResult,
        MutateLoan,
        MutateLoan
    ),
    (
        get_borrow_capacity,
        v1::GetBorrowCapacityRequest,
        v1::GetBorrowCapacityResult,
        GetBorrowCapacity,
        GetBorrowCapacity
    ),
    (
        get_borrow_interest,
        v1::GetBorrowInterestRequest,
        v1::GetBorrowInterestResult,
        GetBorrowInterest,
        GetBorrowInterest
    ),
    (
        get_next_borrow_rate,
        v1::GetNextBorrowRateRequest,
        v1::GetNextBorrowRateResult,
        GetNextBorrowRate,
        GetNextBorrowRate
    ),
);

/// The generated trait's owned market-data stream. The served route uses the
/// shared [`crate::MarketStreamDelivery`] and its encoder, which writes an
/// event's feed key from the shared key; this stream exists for the trait's
/// owned type and materializes each item's wire message.
pub struct OwnedMarketStream {
    inner: TrackedStream<crate::market_hub::HubSubscription>,
}

impl Stream for OwnedMarketStream {
    type Item = Result<v1::MarketStreamItem, Status>;

    fn poll_next(
        mut self: Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        match Pin::new(&mut self.inner).poll_next(cx) {
            std::task::Poll::Ready(Some(Ok(delivery))) => {
                std::task::Poll::Ready(Some(Ok(delivery.into_owned_item())))
            }
            std::task::Poll::Ready(Some(Err(status))) => std::task::Poll::Ready(Some(Err(status))),
            std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
            std::task::Poll::Pending => std::task::Poll::Pending,
        }
    }
}

#[tonic::async_trait]
impl v1::market_data_service_server::MarketDataService for ExiGrpcHandlers {
    type StreamMarketDataStream = OwnedMarketStream;
    type StreamBookStream = TrackedStream<crate::BookSubscription>;

    async fn stream_book(
        &self,
        request: Request<v1::BookSubscriptionRequest>,
    ) -> Result<Response<Self::StreamBookStream>, Status> {
        let client = exi_client(&request);
        let request = request.into_inner();
        request
            .validate_contract()
            .map_err(invalid_contract_status)?;
        let books = self
            .books
            .as_ref()
            .ok_or_else(|| Status::unavailable("EXI book acquisition is not configured"))?;
        let instrument = request
            .instrument
            .as_ref()
            .expect("validated book request has an instrument");
        let catalog = self
            .catalog_registry
            .list(&v1::ListCatalogRequest {
                include_additional_futures_products: false,
                scope: Some(v1::CatalogScope {
                    venue: instrument.venue,
                    market_type: instrument.market_type,
                }),
                venue_symbol: Some(instrument.venue_symbol.clone()),
            })
            .map_err(catalog_status)?;
        match catalog.outcome {
            Some(v1::list_catalog_result::Outcome::Snapshot(snapshot)) => {
                let record = snapshot
                    .instruments
                    .iter()
                    .find(|record| record.instrument.as_ref() == Some(instrument))
                    .ok_or_else(|| {
                        Status::failed_precondition(
                            "book instrument is absent from the current catalog",
                        )
                    })?;
                if ![v1::EventFamily::DepthSnapshot, v1::EventFamily::DepthDelta]
                    .iter()
                    .all(|family| record.supported_families.contains(&(*family as i32)))
                {
                    return Err(Status::failed_precondition(
                        "instrument has no live book source",
                    ));
                }
            }
            Some(v1::list_catalog_result::Outcome::Problem(problem)) => {
                return Err(Status::failed_precondition(problem.detail));
            }
            None => return Err(Status::internal("catalog result has no outcome")),
        }
        let venue = v1::ExiVenue::try_from(instrument.venue).expect("validated instrument venue");
        let adapter = exi_venues::venue_registry::venue(venue)
            .ok_or_else(|| Status::failed_precondition("book venue is not implemented"))?;
        let source = adapter
            .book_source(instrument)
            .map_err(|error| Status::failed_precondition(error.to_string()))?;
        let fact = v1::ConsumerStreamFact {
            kind: v1::ConsumerStreamKind::Book as i32,
            demand_class: request.demand_class,
            instrument: request.instrument.clone(),
            ..v1::ConsumerStreamFact::default()
        };
        let subscription = books.subscribe(request, source.feeds, source.depth)?;
        let guard = self.consumer_stream(&client, fact);
        Ok(Response::new(TrackedStream::new(subscription, guard)))
    }

    async fn stream_market_data(
        &self,
        request: tonic::Request<v1::MarketStreamRequest>,
    ) -> Result<tonic::Response<Self::StreamMarketDataStream>, tonic::Status> {
        let (subscription, guard) = self.open_market_stream(request).await?;
        Ok(tonic::Response::new(OwnedMarketStream {
            inner: TrackedStream::new(subscription, guard),
        }))
    }
}

impl ExiGrpcHandlers {
    /// Validate one market-data request and open its admitted subscription.
    /// The served route encodes its shared deliveries; the generated trait's
    /// owned stream uses the same opener.
    async fn open_market_stream(
        &self,
        request: tonic::Request<v1::MarketStreamRequest>,
    ) -> Result<(crate::market_hub::HubSubscription, ConsumerStreamGuard), tonic::Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        let demand = self
            .market_demand
            .as_ref()
            .ok_or_else(|| tonic::Status::unavailable("EXI market data is not configured"))?;
        let hub = self
            .market_hub
            .as_ref()
            .ok_or_else(|| tonic::Status::unavailable("EXI market data is not configured"))?;
        let client = exi_client(&request);
        let request = request.into_inner();
        // A successor still relaying cannot itself be relayed: a plan naming
        // this process would otherwise relay nothing, forever.
        if request.consumer == crate::rollout_handshake::RELAY_CLIENT_ID
            && self
                .predecessor
                .as_ref()
                .is_some_and(|predecessor| !predecessor.is_gone())
        {
            return Err(tonic::Status::failed_precondition(
                "this EXI is itself still relaying from its predecessor",
            ));
        }
        let class = crate::demand::DemandClass::from_contract(request.demand_class);
        let admission = demand
            .admit_stream(
                &request.feeds,
                &self.catalog_registry,
                self.catalog_refresh.as_ref(),
            )
            .await
            .map_err(catalog_status)?;
        let fact = v1::ConsumerStreamFact {
            kind: v1::ConsumerStreamKind::MarketData as i32,
            consumer: Some(request.consumer.trim().to_owned())
                .filter(|consumer| !consumer.is_empty()),
            demand_class: request.demand_class,
            admissions: admission.results.clone(),
            ..v1::ConsumerStreamFact::default()
        };
        tracing::info!(
            consumer = %request.consumer,
            demand_class = ?class,
            requested = request.feeds.len(),
            admitted = admission.feeds.len(),
            "EXI market-data stream opened"
        );
        let interest = demand
            .open_stream(class, &admission.feeds)
            .map_err(market_data_status)?;
        let relay = if let Some(predecessor) = &self.predecessor {
            let admitted = request
                .feeds
                .iter()
                .filter(|demand| {
                    admission
                        .feeds
                        .iter()
                        .any(|feed| demand.feed_key.as_ref() == Some(&feed.feed_key))
                })
                .cloned()
                .collect::<Vec<_>>();
            predecessor
                .relay(hub, demand, request.demand_class, &admitted)
                .await?
        } else {
            None
        };
        let open_spans = admission
            .feeds
            .iter()
            .filter(|feed| feed.open_span_candle)
            .map(|feed| feed.feed_key.clone())
            .collect::<Vec<_>>();
        let subscription = hub
            .subscribe(request.consumer, admission, interest)
            .map_err(market_stream_status)?;
        if let Some(pump) = relay {
            tokio::spawn(pump);
        }
        // Each open-span read starts after the subscriber exists, so a venue
        // event that reaches the stream before the answer is seen. The read
        // outlives the server span; its venue spans stay in the stream's trace.
        if let Some(historical) = &self.historical_klines {
            for feed_key in open_spans {
                let (hub, historical) = (Arc::clone(hub), Arc::clone(historical));
                let client_id = client.client_id().to_owned();
                let subscriber_id = subscription.subscriber_id();
                tokio::spawn(tracing::Instrument::in_current_span(async move {
                    let delivered = match historical
                        .open_span_candle(&client_id, class, &feed_key)
                        .await
                    {
                        Ok(candle) => hub
                            .deliver_open_span_candle(subscriber_id, candle)
                            .map_err(|error| error.to_string()),
                        Err(error) => Err(error.to_string()),
                    };
                    if let Err(error) = delivered {
                        tracing::warn!(
                            %error,
                            feed_key = ?feed_key,
                            "EXI could not answer a stream's open-span demand"
                        );
                    }
                }));
            }
        }
        let guard = self.consumer_stream(&client, fact);
        subscription.measure_queue(guard.counters());
        Ok((subscription, guard))
    }
}

macro_rules! impl_catalog_service {
    ($(($method:ident, $request:ty, $response:ty, $call:ident)),+ $(,)?) => {
#[tonic::async_trait]
impl v1::catalog_service_server::CatalogService for ExiGrpcHandlers {
    async fn get_catalog_state(
        &self,
        _request: Request<v1::GetCatalogStateRequest>,
    ) -> Result<Response<v1::GetCatalogStateResponse>, Status> {
        validated_response(self.catalog_registry.observe().map_err(catalog_status)?)
    }

    async fn list_catalog(
        &self,
        request: Request<v1::ListCatalogRequest>,
    ) -> Result<Response<v1::ListCatalogResult>, Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        let result = self
            .catalog_registry
            .list(request.get_ref())
            .map_err(catalog_status)?;
        // A lookup miss may just mean the catalog is stale (a newly listed
        // symbol); demand a scoped refresh so the next lookup can succeed rather
        // than waiting for the periodic sweep.
        if let (Some(refresh), Some(scope)) =
            (&self.catalog_refresh, request.get_ref().scope.as_ref())
        {
            refresh.consider(scope, &result);
        }
        validated_response(result)
    }

    async fn get_funding_rates(
        &self,
        request: Request<v1::GetFundingRatesRequest>,
    ) -> Result<Response<v1::GetFundingRatesResult>, Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        validated_response(
            self.supplement_cache
                .funding_rates(request.get_ref())
                .map_err(|_| Status::internal("EXI funding-rate cache unavailable"))?,
        )
    }

    async fn get_open_interest(
        &self,
        request: Request<v1::GetOpenInterestRequest>,
    ) -> Result<Response<v1::GetOpenInterestResult>, Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        validated_response(
            self.supplement_cache
                .open_interest(request.get_ref())
                .map_err(|_| Status::internal("EXI open-interest cache unavailable"))?,
        )
    }

    async fn get_exchange_time(
        &self,
        request: Request<v1::GetExchangeTimeRequest>,
    ) -> Result<Response<v1::GetExchangeTimeResult>, Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        let client = exi_client(&request);
        let scope = request
            .get_ref()
            .scope
            .as_ref()
            .expect("validated exchange-time request has a scope");
        let historical = self
            .historical_klines
            .as_ref()
            .ok_or_else(|| Status::unavailable("EXI historical service is not configured"))?;
        let outcome = match historical
            .exchange_time(client.client_id(), client.deadline(), scope)
            .await
        {
            Ok(snapshot) => v1::get_exchange_time_result::Outcome::Snapshot(snapshot),
            Err(error) => {
                v1::get_exchange_time_result::Outcome::Problem(exchange_time_problem(&error))
            }
        };
        validated_response(v1::GetExchangeTimeResult {
            outcome: Some(outcome),
        })
    }

    async fn get_rate_limit_state(
        &self,
        request: Request<v1::GetRateLimitStateRequest>,
    ) -> Result<Response<v1::GetRateLimitStateResult>, Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        let scope = request
            .get_ref()
            .scope
            .as_ref()
            .expect("validated rate-limit request has a scope");
        let historical = self
            .historical_klines
            .as_ref()
            .ok_or_else(|| Status::unavailable("EXI historical service is not configured"))?;
        let operation_class = request
            .get_ref()
            .operation_class
            .and_then(|value| v1::RateLimitOperationClass::try_from(value).ok())
            .unwrap_or(v1::RateLimitOperationClass::PublicSupplement);
        let outcome = match historical
            .rest_authority()
            .rate_limit_state(scope, operation_class)
        {
            Ok(state) => v1::get_rate_limit_state_result::Outcome::Batch(v1::RateLimitStateBatch {
                states: vec![state],
            }),
            Err(_) => v1::get_rate_limit_state_result::Outcome::Problem(problem(
                EXI_ERROR_BASE + 20,
                v1::ProblemCategory::RateLimit,
                "rate-limit state is unavailable",
                v1::RetryDisposition::Retryable,
            )),
        };
        validated_response(v1::GetRateLimitStateResult {
            outcome: Some(outcome),
        })
    }

            $(
                async fn $method(&self, request: Request<$request>) -> Result<Response<$response>,Status> {
                    use crate::venue::history_acquisition::{PublicHistoryCall,PublicHistoryReply,history_problem};
                    request.get_ref().validate_contract().map_err(invalid_contract_status)?;
                    let client=exi_client(&request);
                    let call=PublicHistoryCall::$call(request.into_inner());
                    let (venue, _) = call.venue_market().map_err(invalid_contract_status)?;
                    let key_required = exi_venues::venue_registry::venue(venue).is_some_and(|adapter| adapter.history_key_required(&call));
                    let credential = if key_required {
                        let account = call.credential_account().cloned().unwrap_or(v1::AccountIdentity { venue: venue as i32, account_uid: String::new() });
                        match self.execution.public_history_key(&account) {
                            Ok(key) => Some(key),
                            Err(problem) => {
                                let PublicHistoryReply::$call(result) = call.refusal(problem) else { unreachable!() };
                                return validated_response(result);
                            }
                        }
                    } else { None };
                    let reply=if let Some(service)=&self.historical_klines { service.history(client.scope(),&call,credential,&self.catalog_registry).await.map_err(|e| Status::internal(e.to_string()))? } else { call.refusal(history_problem(v1::HistoricalPageProblemId::SourceMappingUnavailable,"historical service is unavailable on this EXI")) };
                    let PublicHistoryReply::$call(result)=reply else { return Err(Status::internal("EXI historical reply type mismatch")); };
                    validated_response(result)
                }
            )+
    async fn get_historical_klines(
        &self,
        request: Request<v1::HistoricalKlineRequest>,
    ) -> Result<Response<v1::HistoricalKlineResult>, Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        let client = exi_client(&request);
        let historical = self
            .historical_klines
            .as_ref()
            .ok_or_else(|| Status::unavailable("EXI historical service is not configured"))?;
        validated_response(
            historical
                .get(client.client_id(), client.deadline(), request.get_ref())
                .await,
        )
    }

    async fn get_risk_tiers(
        &self,
        request: Request<v1::GetRiskTiersRequest>,
    ) -> Result<Response<v1::GetRiskTiersResult>, Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        let client = exi_client(&request);
        let historical = self
            .historical_klines
            .as_ref()
            .ok_or_else(|| Status::unavailable("EXI historical service is not configured"))?;
        validated_response(
            historical
                .get_risk_tiers(client.client_id(), client.deadline(), request.get_ref())
                .await,
        )
    }

    async fn get_historical_mark_price_klines(
        &self,
        request: Request<v1::HistoricalMarkPriceKlineRequest>,
    ) -> Result<Response<v1::HistoricalMarkPriceKlineResult>, Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        let client = exi_client(&request);
        let historical = self
            .historical_klines
            .as_ref()
            .ok_or_else(|| Status::unavailable("EXI historical service is not configured"))?;
        validated_response(
            historical
                .get_mark_price_klines(client.client_id(), client.deadline(), request.get_ref())
                .await,
        )
    }

    async fn get_historical_funding_rates(
        &self,
        request: Request<v1::HistoricalFundingRateRequest>,
    ) -> Result<Response<v1::HistoricalFundingRateResult>, Status> {
        request
            .get_ref()
            .validate_contract()
            .map_err(invalid_contract_status)?;
        let client = exi_client(&request);
        let historical = self
            .historical_klines
            .as_ref()
            .ok_or_else(|| Status::unavailable("EXI historical service is not configured"))?;
        validated_response(
            historical
                .get_funding_rates(client.client_id(), client.deadline(), request.get_ref())
                .await,
        )
    }
}
    };
}

impl_catalog_service!(
    (
        get_historical_trades,
        v1::HistoricalTradeRequest,
        v1::HistoricalTradeResult,
        GetHistoricalTrades
    ),
    (
        get_historical_bbo,
        v1::HistoricalBboRequest,
        v1::HistoricalBboResult,
        GetHistoricalBbo
    ),
    (
        get_historical_mark_prices,
        v1::HistoricalMarkPriceRequest,
        v1::HistoricalMarkPriceResult,
        GetHistoricalMarkPrices
    ),
    (
        get_historical_index_prices,
        v1::HistoricalIndexPriceRequest,
        v1::HistoricalIndexPriceResult,
        GetHistoricalIndexPrices
    ),
    (
        get_historical_index_price_klines,
        v1::HistoricalIndexPriceKlineRequest,
        v1::HistoricalIndexPriceKlineResult,
        GetHistoricalIndexPriceKlines
    ),
    (
        get_historical_open_interest,
        v1::HistoricalOpenInterestRequest,
        v1::HistoricalOpenInterestResult,
        GetHistoricalOpenInterest
    ),
    (
        get_historical_long_short_ratios,
        v1::HistoricalLongShortRatioRequest,
        v1::HistoricalLongShortRatioResult,
        GetHistoricalLongShortRatios
    ),
    (
        get_historical_top_trader_ratios,
        v1::HistoricalTopTraderRatioRequest,
        v1::HistoricalTopTraderRatioResult,
        GetHistoricalTopTraderRatios
    ),
    (
        get_historical_taker_volumes,
        v1::HistoricalTakerVolumeRequest,
        v1::HistoricalTakerVolumeResult,
        GetHistoricalTakerVolumes
    ),
    (
        get_historical_liquidations,
        v1::HistoricalLiquidationRequest,
        v1::HistoricalLiquidationResult,
        GetHistoricalLiquidations
    ),
    (
        get_historical_continuous_klines,
        v1::HistoricalContinuousKlineRequest,
        v1::HistoricalContinuousKlineResult,
        GetHistoricalContinuousKlines
    ),
    (
        get_historical_rate_klines,
        v1::HistoricalRateKlineRequest,
        v1::HistoricalRateKlineResult,
        GetHistoricalRateKlines
    ),
    (
        get_recent_depth_commits,
        v1::RecentDepthCommitRequest,
        v1::RecentDepthCommitResult,
        GetRecentDepthCommits
    ),
    (
        get_recent_index_prices,
        v1::RecentIndexPriceRequest,
        v1::RecentIndexPriceResult,
        GetRecentIndexPrices
    ),
);

fn market_data_status(error: crate::DemandError) -> tonic::Status {
    match error {
        crate::DemandError::Contract(e) => invalid_contract_status(e),
        _ => tonic::Status::internal(error.to_string()),
    }
}

fn market_stream_status(error: crate::MarketStreamHubError) -> tonic::Status {
    match error {
        crate::MarketStreamHubError::ShuttingDown => tonic::Status::unavailable(error.to_string()),
        crate::MarketStreamHubError::Contract(error) => invalid_contract_status(error),
        _ => tonic::Status::internal(error.to_string()),
    }
}

fn catalog_status(error: CatalogRegistryError) -> Status {
    match error {
        CatalogRegistryError::Contract(error) => invalid_contract_status(error),
        _ => Status::failed_precondition(error.to_string()),
    }
}

fn exchange_time_problem(error: &HistoricalKlineServiceError) -> v1::Problem {
    let (category, disposition, title) = match error {
        HistoricalKlineServiceError::RateLimited(_)
        | HistoricalKlineServiceError::SchedulerAdmission(_) => (
            v1::ProblemCategory::RateLimit,
            v1::RetryDisposition::Retryable,
            "exchange-time request was throttled",
        ),
        HistoricalKlineServiceError::VenueAdapterMissing => (
            v1::ProblemCategory::Capability,
            v1::RetryDisposition::Terminal,
            "exchange-time venue adapter is not compiled",
        ),
        _ => (
            v1::ProblemCategory::Upstream,
            v1::RetryDisposition::Retryable,
            "exchange-time observation failed",
        ),
    };
    problem(EXI_ERROR_BASE + 21, category, title, disposition)
}

#[derive(Debug, Error)]
pub enum GrpcServeError {
    #[error("EXI gRPC transport failed: {0}")]
    Transport(#[from] tonic::transport::Error),
}

pub struct ExiGrpcServer {
    handlers: ExiGrpcHandlers,
    http2_limits: Option<GrpcHttp2Limits>,
    first_accept: Option<Box<dyn FnOnce() + Send + 'static>>,
}

/// Wraps the incoming-connection stream so the caller learns when the server is
/// actually polling for connections, rather than when its task was first polled.
/// By the time this stream is polled every service is registered on the router,
/// and the listener is armed with this
/// runtime's reactor — so the notification is evidence about the server stack,
/// not merely about the scheduler.
struct FirstAcceptNotifier<S> {
    incoming: S,
    notify: Option<Box<dyn FnOnce() + Send + 'static>>,
}

impl<S> Stream for FirstAcceptNotifier<S>
where
    S: Stream + Unpin,
{
    type Item = S::Item;

    fn poll_next(
        mut self: Pin<&mut Self>,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        if let Some(notify) = self.notify.take() {
            notify();
        }
        Pin::new(&mut self.incoming).poll_next(context)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GrpcHttp2Limits {
    stream_window_bytes: NonZeroU32,
    connection_window_bytes: NonZeroU32,
}

impl GrpcHttp2Limits {
    #[must_use]
    pub const fn new(stream_window_bytes: NonZeroU32, connection_window_bytes: NonZeroU32) -> Self {
        Self {
            stream_window_bytes,
            connection_window_bytes,
        }
    }

    #[must_use]
    pub const fn stream_window_bytes(self) -> u32 {
        self.stream_window_bytes.get()
    }

    #[must_use]
    pub const fn connection_window_bytes(self) -> u32 {
        self.connection_window_bytes.get()
    }
}

impl ExiGrpcServer {
    #[must_use]
    pub fn new(handlers: ExiGrpcHandlers) -> Self {
        Self {
            handlers,
            http2_limits: None,
            first_accept: None,
        }
    }

    #[must_use]
    pub const fn with_http2_limits(mut self, limits: GrpcHttp2Limits) -> Self {
        self.http2_limits = Some(limits);
        self
    }

    /// Runs `notify` the first time the built server polls for an incoming
    /// connection. Startup uses this as the private face's running evidence.
    #[must_use]
    pub fn on_first_accept<F>(mut self, notify: F) -> Self
    where
        F: FnOnce() + Send + 'static,
    {
        self.first_accept = Some(Box::new(notify));
        self
    }

    pub async fn serve<F>(
        self,
        binding: BoundPrivateService,
        shutdown: F,
    ) -> Result<(), GrpcServeError>
    where
        F: Future<Output = ()> + Send + 'static,
    {
        let (listener, _binding) = binding.into_parts();
        let mut server = tonic::transport::Server::builder().trace_fn(|request| {
            exi_telemetry::server_span(
                request.method().as_str(),
                request.uri().path(),
                request.headers().iter().filter_map(|(name, value)| {
                    value.to_str().ok().map(|value| (name.as_str(), value))
                }),
            )
        });
        if let Some(limits) = self.http2_limits {
            server = server
                .initial_stream_window_size(Some(limits.stream_window_bytes()))
                .initial_connection_window_size(Some(limits.connection_window_bytes()));
        }
        let measurements = self.handlers.measurements();
        server
            .layer(InterceptorLayer::new(move |request| {
                identify_client_request(request, &measurements)
            }))
            .add_service(v1::discovery_service_server::DiscoveryServiceServer::new(
                self.handlers.clone(),
            ))
            .add_service(v1::execution_service_server::ExecutionServiceServer::new(
                self.handlers.clone(),
            ))
            .add_service(
                v1::administration_service_server::AdministrationServiceServer::new(
                    self.handlers.clone(),
                ),
            )
            .add_service(market_data_stream_service::MarketDataStreamService::new(
                self.handlers.clone(),
            ))
            .add_service(v1::catalog_service_server::CatalogServiceServer::new(
                self.handlers,
            ))
            .serve_with_incoming_shutdown(
                FirstAcceptNotifier {
                    incoming: tokio_stream::wrappers::TcpListenerStream::new(listener),
                    notify: self.first_accept,
                },
                shutdown,
            )
            .await?;
        Ok(())
    }
}

// tonic's Status is unboxed (176 bytes).
#[allow(clippy::result_large_err)]
fn identify_client_request(
    mut request: Request<()>,
    measurements: &Measurements,
) -> Result<Request<()>, Status> {
    let metadata = request.metadata();
    let client_id = metadata
        .get(CLIENT_ID_METADATA)
        .and_then(|value| value.to_str().ok());
    let deadline = metadata
        .get(GRPC_TIMEOUT_METADATA)
        .and_then(|value| value.to_str().ok())
        .and_then(crate::client::grpc_timeout_budget)
        .and_then(|budget| Instant::now().checked_add(budget));
    let client = client_id
        .map(ExiClient::new)
        .unwrap_or_else(ExiClient::neutral)
        .with_deadline(deadline);
    measurements.client_request(client.client_id());
    request.extensions_mut().insert(client);
    Ok(request)
}

fn exi_client<T>(request: &Request<T>) -> ExiClient {
    request
        .extensions()
        .get::<ExiClient>()
        .cloned()
        .unwrap_or_else(ExiClient::neutral)
}

// tonic's Status is unboxed (176 bytes).
#[allow(clippy::result_large_err)]
fn validated_response<T>(value: T) -> Result<Response<T>, Status>
where
    T: ValidateContract,
{
    value
        .validate_contract()
        .map_err(internal_contract_status)?;
    Ok(Response::new(value))
}

fn invalid_contract_status(error: ContractValidationError) -> Status {
    Status::invalid_argument(error.to_string())
}

/// EXI's own response broke the contract: the reason is logged and answered.
fn internal_contract_status(error: ContractValidationError) -> Status {
    tracing::error!(error = %error, "EXI produced an invalid contract response");
    Status::internal(format!(
        "EXI produced an invalid contract response: {error}"
    ))
}

fn execution_status(error: crate::ExecutionRuntimeError) -> Status {
    match error {
        crate::ExecutionRuntimeError::Contract(error) => invalid_contract_status(error),
        crate::ExecutionRuntimeError::ContextInvalid(message) => {
            Status::invalid_argument(format!("EXI execution context is invalid: {message}"))
        }
        crate::ExecutionRuntimeError::DataIntegrityViolation(message) => {
            Status::internal(format!("EXI execution data integrity violation: {message}"))
        }
        crate::ExecutionRuntimeError::ContractViolation(message) => {
            Status::invalid_argument(format!("EXI execution contract violation: {message}"))
        }
        crate::ExecutionRuntimeError::InvalidOperation => {
            Status::failed_precondition("EXI execution operation cannot be performed")
        }
        crate::ExecutionRuntimeError::Internal => Status::internal("EXI execution internal error"),
        // Not declared for the venue: a terminal refusal, never an outage.
        crate::ExecutionRuntimeError::MissingAccount => {
            Status::not_found("EXI serves no account for this venue")
        }
        crate::ExecutionRuntimeError::AccountNotDeclared => {
            Status::not_found("the addressed account UID is not configured on this EXI")
        }
        error @ crate::ExecutionRuntimeError::ScopeNotDeclared(_) => {
            Status::not_found(error.to_string())
        }
        // EXI waits for its store before it serves an account: an outage.
        error @ crate::ExecutionRuntimeError::Waiting(_) => Status::unavailable(error.to_string()),
        error => {
            // Name the refusing variant; the status code stays, so consumer handling does not change.
            tracing::warn!(error = %error, "EXI execution capability unavailable");
            Status::failed_precondition(format!("EXI execution capability is unavailable: {error}"))
        }
    }
}

fn problem(
    error_id: u32,
    category: v1::ProblemCategory,
    title: &str,
    disposition: v1::RetryDisposition,
) -> v1::Problem {
    v1::Problem {
        error_id,
        category: category as i32,
        title: title.to_owned(),
        detail: String::new(),
        retry_disposition: disposition as i32,
        retry_after: None,
        field_violations: Vec::new(),
        authenticated_transport_incident: None,
        historical_refusal: None,
        instrument: None,
        fills_history_refusal: None,
    }
}

/// The served market-data route.
///
/// The generated server encodes an owned `MarketStreamItem`, whose event owns
/// its feed key. A delivered event keeps its key shared with the hub's
/// sequence state, so serving that route through the generated encoder would
/// copy the key per delivered event. This service serves the market-data
/// stream with [`crate::market_stream_wire::MarketStreamCodec`], which writes
/// the same contract bytes and takes the key's field from the shared key, and
/// routes every other MarketDataService path to the generated server
/// unchanged.
mod market_data_stream_service {
    use super::{ExiGrpcHandlers, Status, TrackedStream};
    use crate::market_hub::HubSubscription;
    use crate::market_stream_wire::MarketStreamCodec;
    use crate::MarketStreamDelivery;
    use exi_contract::v1;
    use std::future::Future;
    use std::pin::Pin;
    use std::task::{Context, Poll};
    use tonic::codegen::*;

    #[derive(Clone)]
    pub(super) struct MarketDataStreamService {
        handlers: ExiGrpcHandlers,
        generated: v1::market_data_service_server::MarketDataServiceServer<ExiGrpcHandlers>,
    }

    impl MarketDataStreamService {
        pub(super) fn new(handlers: ExiGrpcHandlers) -> Self {
            Self {
                generated: v1::market_data_service_server::MarketDataServiceServer::new(
                    handlers.clone(),
                ),
                handlers,
            }
        }
    }

    impl tonic::server::NamedService for MarketDataStreamService {
        const NAME: &'static str = "exi.v1.MarketDataService";
    }

    impl<B> Service<http::Request<B>> for MarketDataStreamService
    where
        B: Body + Send + 'static,
        B::Error: Into<StdError> + Send + 'static,
    {
        type Response = http::Response<tonic::body::Body>;
        type Error = std::convert::Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;

        fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }

        fn call(&mut self, request: http::Request<B>) -> Self::Future {
            if request.uri().path() == "/exi.v1.MarketDataService/StreamMarketData" {
                let handlers = self.handlers.clone();
                Box::pin(async move {
                    let mut grpc = tonic::server::Grpc::new(MarketStreamCodec);
                    Ok(grpc
                        .server_streaming(MarketStreamHandler { handlers }, request)
                        .await)
                })
            } else {
                self.generated.call(request)
            }
        }
    }

    /// Opens the admitted subscription and returns its shared-delivery stream;
    /// the codec writes each item's wire bytes.
    struct MarketStreamHandler {
        handlers: ExiGrpcHandlers,
    }

    impl tonic::server::ServerStreamingService<v1::MarketStreamRequest> for MarketStreamHandler {
        type Response = MarketStreamDelivery;
        type ResponseStream = TrackedStream<HubSubscription>;
        type Future = Pin<
            Box<
                dyn Future<Output = Result<tonic::Response<Self::ResponseStream>, Status>>
                    + Send
                    + 'static,
            >,
        >;

        fn call(&mut self, request: tonic::Request<v1::MarketStreamRequest>) -> Self::Future {
            let handlers = self.handlers.clone();
            Box::pin(async move {
                let (subscription, guard) = handlers.open_market_stream(request).await?;
                Ok(tonic::Response::new(TrackedStream::new(
                    subscription,
                    guard,
                )))
            })
        }
    }
}

fn resolve_standard_margin_terms(
    adapter: &dyn exi_venues::venue::adapter::Venue,
    method: v1::MarginMethod,
    instrument: &v1::InstrumentIdentity,
    response: v1::DerivativesConfigurationResult,
) -> v1::get_margin_terms_result::Outcome {
    use v1::get_margin_terms_result::Outcome;
    match response
        .outcome
        .expect("validated derivatives configuration result has an outcome")
    {
        v1::derivatives_configuration_result::Outcome::Configuration(config) => {
            match config
                .margin_model
                .and_then(|value| v1::DerivativesMarginModel::try_from(value).ok())
            {
                Some(model @ v1::DerivativesMarginModel::CrossStandard) => {
                    let observed_at = config
                        .observed_at
                        .expect("validated derivatives configuration has observed_at");
                    match adapter.standard_margin_formula(
                        instrument,
                        observed_at,
                        "private/get_account_summary".to_owned(),
                    ) {
                        Ok(formula) => Outcome::Terms(Box::new(v1::MarginTerms {
                            table: None,
                            notional_coefficient: None,
                            account_scope: config.account_scope,
                            method: Some(method),
                            standard_margin_formula: Some(formula),
                            account_margin_model: Some(model as i32),
                        })),
                        Err(problem) => Outcome::Problem(problem),
                    }
                }
                Some(model) => {
                    Outcome::Problem(exi_venues::venue::language::unsupported_problem(&format!(
                        "margin terms are not declared for account margin model {}",
                        model.as_str_name()
                    )))
                }
                None => Outcome::Problem(exi_venues::venue::language::unsupported_problem(
                    "margin terms require a venue-stated account margin model",
                )),
            }
        }
        v1::derivatives_configuration_result::Outcome::Failure(failure) => Outcome::Problem(
            exi_venues::venue::dispatch::private_failure_problem(*failure),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use exi_contract::{format_instrument_id, ValidateContract};

    fn coinbase_btc() -> v1::InstrumentIdentity {
        v1::InstrumentIdentity {
            instrument_id: format_instrument_id(
                v1::ExiVenue::Coinbase,
                v1::MarketType::Futures,
                "BTCUSDCPERP",
            ),
            venue: v1::ExiVenue::Coinbase as i32,
            market_type: v1::MarketType::Futures as i32,
            venue_symbol: "BTCUSDCPERP".into(),
        }
    }

    fn coinbase_scope() -> v1::ExecutionAccountScope {
        v1::ExecutionAccountScope {
            account: Some(v1::AccountIdentity {
                venue: v1::ExiVenue::Coinbase as i32,
                account_uid: "cb-uid".into(),
            }),
            wallet: v1::WalletKind::Futures as i32,
        }
    }

    fn config_result(
        model: Option<v1::DerivativesMarginModel>,
    ) -> v1::DerivativesConfigurationResult {
        v1::DerivativesConfigurationResult {
            outcome: Some(
                v1::derivatives_configuration_result::Outcome::Configuration(Box::new(
                    v1::DerivativesConfiguration {
                        account_scope: Some(coinbase_scope()),
                        instrument: None,
                        margin_model: model.map(|m| m as i32),
                        custom_leverage: None,
                        maximum_leverage: None,
                        observed_at: Some(v1::Timestamp {
                            epoch_value: 1_700_000_000_000,
                            unit: v1::TimeUnit::Milliseconds as i32,
                            kind: v1::TimestampKind::Producer as i32,
                        }),
                    },
                )),
            ),
        }
    }

    // Rule: Coinbase `GetMarginTerms` serves the published standard-margin
    // formula for a `cross_sm` account and returns a typed not-declared
    // problem naming the account model for `cross_pm` (or absent model).
    // Module/interface: `resolve_standard_margin_terms` in `grpc.rs`.
    #[test]
    fn coinbase_margin_terms_gates_on_account_margin_model() {
        let adapter = exi_venues::venue_registry::venue(v1::ExiVenue::Coinbase).unwrap();
        let method = adapter.margin_terms().unwrap().method;
        let inst = coinbase_btc();

        let cross_sm = resolve_standard_margin_terms(
            adapter,
            method.clone(),
            &inst,
            config_result(Some(v1::DerivativesMarginModel::CrossStandard)),
        );
        let terms = match cross_sm {
            v1::get_margin_terms_result::Outcome::Terms(terms) => terms,
            other => panic!("expected Terms for cross_sm, got {other:?}"),
        };
        terms
            .validate_contract()
            .expect("cross_sm MarginTerms is contract-valid");
        assert_eq!(
            terms.account_margin_model,
            Some(v1::DerivativesMarginModel::CrossStandard as i32)
        );
        assert_eq!(
            terms
                .standard_margin_formula
                .as_ref()
                .unwrap()
                .tier
                .as_ref()
                .unwrap()
                .tier,
            "Tier 1"
        );

        let cross_pm = resolve_standard_margin_terms(
            adapter,
            method.clone(),
            &inst,
            config_result(Some(v1::DerivativesMarginModel::CrossPortfolio)),
        );
        let problem = match cross_pm {
            v1::get_margin_terms_result::Outcome::Problem(problem) => problem,
            other => panic!("expected Problem for cross_pm, got {other:?}"),
        };
        assert!(
            problem
                .detail
                .contains("DERIVATIVES_MARGIN_MODEL_CROSS_PORTFOLIO"),
            "cross_pm refusal must name its account model: {problem:?}"
        );

        let missing_model =
            resolve_standard_margin_terms(adapter, method, &inst, config_result(None));
        assert!(matches!(
            missing_model,
            v1::get_margin_terms_result::Outcome::Problem(_)
        ));
    }
}
