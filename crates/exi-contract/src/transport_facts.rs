use crate::v1;
use crate::validation::{
    known_nonzero_enum, require_nonzero_u64, require_trimmed, validate_authenticated_origin,
    validate_market_type, validate_required_timestamp_kind, validate_timestamp_kind,
    validate_venue,
};
use crate::{ContractValidationError, ValidateContract};

impl ValidateContract for v1::StreamTransportFactsRequest {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        Ok(())
    }
}

impl ValidateContract for v1::PublicSessionFact {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_venue(self.venue)?;
        validate_market_type(self.market_type)?;
        require_nonzero_u64("public_session_fact.session_id", self.session_id)?;
        require_trimmed("public_session_fact.route", &self.route)?;
        require_nonzero_u64(
            "public_session_fact.connection_epoch",
            self.connection_epoch,
        )?;
        known_nonzero_enum::<v1::PublicSessionState>("public_session_fact.state", self.state)?;
        validate_required_timestamp_kind(
            "public_session_fact.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )?;
        if let Some(problem) = &self.problem {
            problem.validate_contract()?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::TransportContainmentFact {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_authenticated_origin("transport_containment_fact.origin", &self.origin)?;
        require_trimmed("transport_containment_fact.incident_id", &self.incident_id)?;
        let state = known_nonzero_enum::<v1::TransportContainmentState>(
            "transport_containment_fact.state",
            self.state,
        )?;
        validate_required_timestamp_kind(
            "transport_containment_fact.opened_at",
            self.opened_at.as_ref(),
            v1::TimestampKind::Producer,
        )?;
        match (state, self.next_probe_at.as_ref()) {
            (v1::TransportContainmentState::Recovered, None) => {}
            (v1::TransportContainmentState::Recovered, Some(_)) => {
                return Err(ContractValidationError::InvalidValue {
                    field: "transport_containment_fact.next_probe_at",
                })
            }
            (_, next_probe_at) => validate_required_timestamp_kind(
                "transport_containment_fact.next_probe_at",
                next_probe_at,
                v1::TimestampKind::Producer,
            )?,
        }
        known_nonzero_enum::<v1::TransportFailurePhase>(
            "transport_containment_fact.last_failure_phase",
            self.last_failure_phase,
        )?;
        require_nonzero_u64("transport_containment_fact.failed_count", self.failed_count)?;
        validate_required_timestamp_kind(
            "transport_containment_fact.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

impl ValidateContract for v1::VenueDeferralFact {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_venue(self.venue)?;
        validate_market_type(self.market_type)?;
        let scope =
            known_nonzero_enum::<v1::VenueDeferralScope>("venue_deferral_fact.scope", self.scope)?;
        let authenticated = matches!(
            scope,
            v1::VenueDeferralScope::Origin | v1::VenueDeferralScope::OrderCount
        );
        match (authenticated, self.origin.as_deref()) {
            (true, Some(origin)) => {
                validate_authenticated_origin("venue_deferral_fact.origin", origin)?;
            }
            (false, None) => {}
            _ => {
                return Err(ContractValidationError::InvalidValue {
                    field: "venue_deferral_fact.origin",
                })
            }
        }
        match (scope, self.account.as_ref()) {
            (v1::VenueDeferralScope::OrderCount, Some(account)) => account.validate_contract()?,
            (v1::VenueDeferralScope::OrderCount, None) => {
                return Err(ContractValidationError::MissingField {
                    field: "venue_deferral_fact.account",
                })
            }
            (_, Some(_)) => {
                return Err(ContractValidationError::InvalidValue {
                    field: "venue_deferral_fact.account",
                })
            }
            (_, None) => {}
        }
        require_trimmed("venue_deferral_fact.venue_evidence", &self.venue_evidence)?;
        validate_required_timestamp_kind(
            "venue_deferral_fact.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )?;
        validate_required_timestamp_kind(
            "venue_deferral_fact.expires_at",
            self.expires_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

impl ValidateContract for v1::ConsumerStreamFact {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        require_nonzero_u64("consumer_stream_fact.stream_id", self.stream_id)?;
        let kind =
            known_nonzero_enum::<v1::ConsumerStreamKind>("consumer_stream_fact.kind", self.kind)?;
        require_trimmed("consumer_stream_fact.client_id", &self.client_id)?;
        if let Some(consumer) = &self.consumer {
            require_trimmed("consumer_stream_fact.consumer", consumer)?;
        }
        if self.demand_class != v1::DemandClass::Unspecified as i32 {
            known_nonzero_enum::<v1::DemandClass>(
                "consumer_stream_fact.demand_class",
                self.demand_class,
            )?;
        }
        validate_required_timestamp_kind(
            "consumer_stream_fact.opened_at",
            self.opened_at.as_ref(),
            v1::TimestampKind::Producer,
        )?;
        if let Some(closed_at) = &self.closed_at {
            validate_timestamp_kind(
                "consumer_stream_fact.closed_at",
                closed_at,
                v1::TimestampKind::Producer,
            )?;
        }
        let market_data = kind == v1::ConsumerStreamKind::MarketData;
        let book = kind == v1::ConsumerStreamKind::Book;
        let private = kind == v1::ConsumerStreamKind::PrivateEvents;
        if !market_data && (self.consumer.is_some() || !self.admissions.is_empty()) {
            return Err(ContractValidationError::InvalidValue {
                field: "consumer_stream_fact.admissions",
            });
        }
        for admission in &self.admissions {
            admission.validate_contract()?;
        }
        match (book, self.instrument.as_ref()) {
            (true, Some(instrument)) => instrument.validate_contract()?,
            (false, None) => {}
            _ => {
                return Err(ContractValidationError::InvalidValue {
                    field: "consumer_stream_fact.instrument",
                })
            }
        }
        match (private, self.account.as_ref()) {
            (true, Some(account)) => account.validate_contract()?,
            (false, None) => {}
            _ => {
                return Err(ContractValidationError::InvalidValue {
                    field: "consumer_stream_fact.account",
                })
            }
        }
        if !private && !self.private_scopes.is_empty() {
            return Err(ContractValidationError::InvalidValue {
                field: "consumer_stream_fact.private_scopes",
            });
        }
        for scope in &self.private_scopes {
            scope.validate_contract()?;
        }
        Ok(())
    }
}

impl ValidateContract for v1::TransportFactItem {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        use v1::transport_fact_item::Item;

        match self.item.as_ref() {
            Some(Item::PublicSession(fact)) => fact.validate_contract(),
            Some(Item::PrivateSource(status)) => status.validate_contract(),
            Some(Item::Containment(fact)) => fact.validate_contract(),
            Some(Item::Deferral(fact)) => fact.validate_contract(),
            Some(Item::ConsumerStream(fact)) => fact.validate_contract(),
            Some(Item::CurrentFactsSent(sent)) => sent.validate_contract(),
            Some(Item::Credential(generation)) => generation.validate_contract(),
            Some(Item::PrivateSourcesStopped(stopped)) => stopped.validate_contract(),
            None => Err(ContractValidationError::MissingField {
                field: "transport_fact_item.item",
            }),
        }
    }
}

impl ValidateContract for v1::PrivateSourcesStopped {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        self.account
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "private_sources_stopped.account",
            })?
            .validate_contract()?;
        validate_required_timestamp_kind(
            "private_sources_stopped.observed_at",
            self.observed_at.as_ref(),
            v1::TimestampKind::Producer,
        )
    }
}

impl ValidateContract for v1::CurrentTransportFactsSent {
    fn validate_contract(&self) -> Result<(), ContractValidationError> {
        validate_required_timestamp_kind(
            "current_transport_facts_sent.sent_at",
            self.sent_at.as_ref(),
            v1::TimestampKind::Producer,
        )?;
        self.producer
            .as_ref()
            .ok_or(ContractValidationError::MissingField {
                field: "current_transport_facts_sent.producer",
            })?
            .validate_contract()
    }
}
