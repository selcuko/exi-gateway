--
-- PostgreSQL database dump
--

SET statement_timeout = 0;
SET lock_timeout = 0;
SET idle_in_transaction_session_timeout = 0;
SET client_encoding = 'UTF8';
SET standard_conforming_strings = on;
SELECT pg_catalog.set_config('search_path', '', false);
SET check_function_bodies = false;
SET xmloption = content;
SET client_min_messages = warning;
SET row_security = off;

--
-- Name: exi; Type: SCHEMA; Schema: -; Owner: -
--

CREATE SCHEMA exi;


SET default_tablespace = '';

SET default_table_access_method = heap;

--
-- Name: account_corrections; Type: TABLE; Schema: exi; Owner: -
--

CREATE TABLE exi.account_corrections (
    venue text NOT NULL,
    account_uid text NOT NULL,
    wallet text NOT NULL,
    market_type text NOT NULL,
    instrument_id text NOT NULL,
    start_time timestamp with time zone NOT NULL,
    end_time_exclusive timestamp with time zone NOT NULL,
    corrected_at timestamp with time zone NOT NULL,
    CONSTRAINT account_corrections_check CHECK ((start_time < end_time_exclusive))
);


--
-- Name: account_ledger; Type: TABLE; Schema: exi; Owner: -
--

CREATE TABLE exi.account_ledger (
    venue text NOT NULL,
    account_uid text NOT NULL,
    wallet text NOT NULL,
    native_kind text NOT NULL,
    native_id text NOT NULL,
    asset text NOT NULL,
    signed_amount text NOT NULL,
    source_time timestamp with time zone NOT NULL,
    order_id text,
    transfer_id text,
    funding_id text,
    observed_at timestamp with time zone NOT NULL
);


--
-- Name: TABLE account_ledger; Type: COMMENT; Schema: exi; Owner: -
--

COMMENT ON TABLE exi.account_ledger IS 'Immutable venue ledger observations; exact signed asset amounts, with no inferred order, transfer or funding ownership';


--
-- Name: executions; Type: TABLE; Schema: exi; Owner: -
--

CREATE TABLE exi.executions (
    venue text NOT NULL,
    account_uid text NOT NULL,
    wallet text NOT NULL,
    market_type text NOT NULL,
    instrument_id text NOT NULL,
    venue_symbol text NOT NULL,
    trade_id text NOT NULL,
    client_order_id text,
    exchange_order_id text,
    side text NOT NULL,
    price text NOT NULL,
    quantity text NOT NULL,
    quote_quantity text NOT NULL,
    commission text NOT NULL,
    commission_asset text NOT NULL,
    is_maker boolean,
    rebate text,
    rebate_asset text,
    realized_pnl text,
    realized_pnl_asset text,
    transact_time timestamp with time zone NOT NULL,
    observed_at timestamp with time zone NOT NULL,
    namespace text DEFAULT 'foreign'::text NOT NULL,
    namespace_provenance text DEFAULT 'unproved'::text NOT NULL,
    transact_time_ns numeric(39,0),
    quote_quantity_origin text,
    is_maker_origin text,
    native_execution_type text,
    forced_cause text,
    position_side text,
    CONSTRAINT executions_forced_cause_check CHECK ((forced_cause = ANY (ARRAY['FORCED_EXECUTION_CAUSE_LIQUIDATION'::text, 'FORCED_EXECUTION_CAUSE_ADL'::text]))),
    CONSTRAINT executions_is_maker_origin_check CHECK ((is_maker_origin = ANY (ARRAY['VENUE'::text, 'DERIVED'::text]))),
    CONSTRAINT executions_position_side_check CHECK ((position_side = ANY (ARRAY['POSITION_SIDE_ONE_WAY'::text, 'POSITION_SIDE_LONG'::text, 'POSITION_SIDE_SHORT'::text]))),
    CONSTRAINT executions_quote_quantity_origin_check CHECK ((quote_quantity_origin = ANY (ARRAY['VENUE'::text, 'DERIVED'::text]))),
    CONSTRAINT exi_executions_maker_origin CHECK (((is_maker IS NOT NULL) OR (is_maker_origin IS NULL)))
);


--
-- Name: movements; Type: TABLE; Schema: exi; Owner: -
--

CREATE TABLE exi.movements (
    kind text NOT NULL,
    venue text NOT NULL,
    account_uid text NOT NULL,
    wallet text,
    destination_wallet text,
    asset text NOT NULL,
    amount text,
    principal text,
    interest text,
    interest_rate text,
    isolated_venue_symbol text,
    venue_symbol text,
    movement_action text,
    status text,
    source_status text,
    exchange_transfer_id text,
    transaction_id text,
    venue_transaction_id text,
    network text,
    address text,
    fee text,
    fee_asset text,
    command_id text,
    session_id text,
    source_time timestamp with time zone NOT NULL,
    observed_at timestamp with time zone NOT NULL,
    namespace text DEFAULT 'foreign'::text NOT NULL,
    namespace_provenance text DEFAULT 'unproved'::text NOT NULL,
    funding_position_side text,
    funding_position_side_origin text,
    funding_position_quantity text,
    funding_side_rate text,
    funding_trade_price text,
    funding_native_side text,
    CONSTRAINT exi_movements_kind CHECK ((kind = ANY (ARRAY['TRANSFER'::text, 'LOAN_MUTATION'::text, 'FUNDING_INCOME'::text, 'BORROW_INTEREST'::text, 'EXTERNAL_TRANSFER'::text])))
);


--
-- Name: native_execution_entries; Type: TABLE; Schema: exi; Owner: -
--

CREATE TABLE exi.native_execution_entries (
    venue text NOT NULL,
    account_uid text NOT NULL,
    wallet text NOT NULL,
    market_type text NOT NULL,
    instrument_id text NOT NULL,
    venue_symbol text NOT NULL,
    entry_id text NOT NULL,
    native_kind text NOT NULL,
    source_sha256 text NOT NULL,
    source_bytes bytea NOT NULL,
    source_time_ns numeric(30,0),
    observed_at timestamp with time zone NOT NULL,
    namespace text NOT NULL,
    client_order_id text,
    exchange_order_id text,
    CONSTRAINT native_execution_entries_entry_id_check CHECK ((entry_id <> ''::text)),
    CONSTRAINT native_execution_entries_native_kind_check CHECK ((native_kind <> ''::text)),
    CONSTRAINT native_execution_entries_source_sha256_check CHECK ((source_sha256 ~ '^[0-9a-f]{64}$'::text))
);


--
-- Name: order_updates; Type: TABLE; Schema: exi; Owner: -
--

CREATE TABLE exi.order_updates (
    venue text NOT NULL,
    account_uid text NOT NULL,
    wallet text NOT NULL,
    market_type text NOT NULL,
    instrument_id text NOT NULL,
    venue_symbol text NOT NULL,
    client_order_id text,
    exchange_order_id text,
    state text NOT NULL,
    terminal_reason text,
    side text,
    order_type text,
    original_size text,
    original_size_kind text,
    price text,
    execution_constraint text,
    position_side text,
    reduce_only boolean,
    command_id text,
    session_id text,
    venue_status text,
    venue_cumulative_filled_quantity text,
    source_time timestamp with time zone,
    observed_at timestamp with time zone NOT NULL,
    margin_mode text,
    margin_side_effect text,
    namespace text DEFAULT 'foreign'::text NOT NULL,
    namespace_provenance text DEFAULT 'unproved'::text NOT NULL,
    source_time_kind integer,
    fact_sha256 text,
    fact_bytes bytea,
    position_side_origin text
);


--
-- Name: orders; Type: TABLE; Schema: exi; Owner: -
--

CREATE TABLE exi.orders (
    venue text NOT NULL,
    account_uid text NOT NULL,
    wallet text NOT NULL,
    market_type text NOT NULL,
    instrument_id text NOT NULL,
    venue_symbol text NOT NULL,
    client_order_id text,
    exchange_order_id text,
    state text NOT NULL,
    terminal_reason text,
    side text,
    order_type text,
    original_size text,
    original_size_kind text,
    price text,
    execution_constraint text,
    position_side text,
    reduce_only boolean,
    command_id text,
    session_id text,
    venue_status text,
    venue_cumulative_filled_quantity text,
    source_time timestamp with time zone,
    observed_at timestamp with time zone NOT NULL,
    margin_mode text,
    margin_side_effect text,
    namespace text DEFAULT 'foreign'::text NOT NULL,
    namespace_provenance text DEFAULT 'unproved'::text NOT NULL,
    source_time_kind integer,
    position_side_origin text,
    source_fact_sha256 text,
    client_order_id_unique boolean DEFAULT true NOT NULL,
    CONSTRAINT exi_orders_identity CHECK (((client_order_id IS NOT NULL) OR (exchange_order_id IS NOT NULL))),
    CONSTRAINT exi_orders_nonunique_label_identity CHECK ((client_order_id_unique OR (exchange_order_id IS NOT NULL))),
    CONSTRAINT exi_orders_position_side_origin CHECK (((position_side IS NOT NULL) OR (position_side_origin IS NULL))),
    CONSTRAINT exi_orders_state CHECK ((state = ANY (ARRAY['LIVE'::text, 'TERMINAL'::text]))),
    CONSTRAINT exi_orders_state_carries_reason CHECK (((state = 'TERMINAL'::text) = (terminal_reason IS NOT NULL))),
    CONSTRAINT exi_orders_terminal_reason CHECK (((terminal_reason IS NULL) OR (terminal_reason = ANY (ARRAY['FILLED'::text, 'CANCELED'::text, 'REJECTED'::text, 'EXPIRED'::text])))),
    CONSTRAINT orders_position_side_origin_check CHECK ((position_side_origin = ANY (ARRAY['VENUE'::text, 'DERIVED'::text])))
);


--
-- Name: venue_credentials; Type: TABLE; Schema: exi; Owner: -
--

CREATE TABLE exi.venue_credentials (
    venue text NOT NULL,
    generation bigint NOT NULL,
    label text NOT NULL,
    key_hint text NOT NULL,
    account_uid text NOT NULL,
    api_key text,
    api_secret text,
    api_passphrase text,
    futures_api_key text,
    futures_api_secret text,
    permissions text[] NOT NULL,
    venue_expires_at timestamp with time zone,
    ip_restricted boolean,
    withdrawals_enabled boolean,
    statement_observed_at timestamp with time zone NOT NULL,
    operator_expires_at timestamp with time zone,
    loaded_at timestamp with time zone NOT NULL,
    retired_at timestamp with time zone,
    venue_account_id text,
    native_account_uid text,
    CONSTRAINT venue_credentials_check CHECK ((((retired_at IS NULL) AND (api_key IS NOT NULL) AND (api_secret IS NOT NULL)) OR ((retired_at IS NOT NULL) AND (api_key IS NULL) AND (api_secret IS NULL) AND (api_passphrase IS NULL) AND (futures_api_key IS NULL) AND (futures_api_secret IS NULL)))),
    CONSTRAINT venue_credentials_generation_check CHECK ((generation > 0))
);


--
-- Name: account_corrections account_corrections_pkey; Type: CONSTRAINT; Schema: exi; Owner: -
--

ALTER TABLE ONLY exi.account_corrections
    ADD CONSTRAINT account_corrections_pkey PRIMARY KEY (venue, account_uid, wallet, market_type, instrument_id);


--
-- Name: account_ledger account_ledger_pkey; Type: CONSTRAINT; Schema: exi; Owner: -
--

ALTER TABLE ONLY exi.account_ledger
    ADD CONSTRAINT account_ledger_pkey PRIMARY KEY (venue, account_uid, wallet, native_kind, native_id);


--
-- Name: native_execution_entries native_execution_entries_pkey; Type: CONSTRAINT; Schema: exi; Owner: -
--

ALTER TABLE ONLY exi.native_execution_entries
    ADD CONSTRAINT native_execution_entries_pkey PRIMARY KEY (venue, account_uid, wallet, market_type, instrument_id, entry_id, source_sha256);


--
-- Name: venue_credentials venue_credentials_pkey; Type: CONSTRAINT; Schema: exi; Owner: -
--

ALTER TABLE ONLY exi.venue_credentials
    ADD CONSTRAINT venue_credentials_pkey PRIMARY KEY (venue, generation);


--
-- Name: exi_executions_full_identity; Type: INDEX; Schema: exi; Owner: -
--

CREATE UNIQUE INDEX exi_executions_full_identity ON exi.executions USING btree (venue, account_uid, wallet, market_type, instrument_id, trade_id);


--
-- Name: exi_loan_transaction_identity; Type: INDEX; Schema: exi; Owner: -
--

CREATE UNIQUE INDEX exi_loan_transaction_identity ON exi.movements USING btree (venue, account_uid, wallet, venue_transaction_id) WHERE ((kind = 'LOAN_MUTATION'::text) AND (venue_transaction_id IS NOT NULL));


--
-- Name: exi_movements_borrow_interest; Type: INDEX; Schema: exi; Owner: -
--

CREATE UNIQUE INDEX exi_movements_borrow_interest ON exi.movements USING btree (venue, account_uid, asset, COALESCE(isolated_venue_symbol, ''::text), source_time, principal, interest) WHERE (kind = 'BORROW_INTEREST'::text);


--
-- Name: exi_movements_caller_identity; Type: INDEX; Schema: exi; Owner: -
--

CREATE UNIQUE INDEX exi_movements_caller_identity ON exi.movements USING btree (venue, account_uid, kind, command_id) WHERE (command_id IS NOT NULL);


--
-- Name: exi_movements_observed_external; Type: INDEX; Schema: exi; Owner: -
--

CREATE UNIQUE INDEX exi_movements_observed_external ON exi.movements USING btree (venue, account_uid, kind, asset, COALESCE(network, ''::text), COALESCE(address, ''::text), source_time) WHERE ((kind = 'EXTERNAL_TRANSFER'::text) AND (exchange_transfer_id IS NULL));


--
-- Name: exi_movements_source_transaction; Type: INDEX; Schema: exi; Owner: -
--

CREATE UNIQUE INDEX exi_movements_source_transaction ON exi.movements USING btree (venue, account_uid, kind, venue_transaction_id) WHERE (venue_transaction_id IS NOT NULL);


--
-- Name: exi_movements_venue_reference; Type: INDEX; Schema: exi; Owner: -
--

CREATE UNIQUE INDEX exi_movements_venue_reference ON exi.movements USING btree (venue, account_uid, exchange_transfer_id) WHERE (exchange_transfer_id IS NOT NULL);


--
-- Name: exi_native_execution_entries_window; Type: INDEX; Schema: exi; Owner: -
--

CREATE INDEX exi_native_execution_entries_window ON exi.native_execution_entries USING btree (venue, account_uid, wallet, market_type, instrument_id, source_time_ns);


--
-- Name: exi_order_updates_fact; Type: INDEX; Schema: exi; Owner: -
--

CREATE UNIQUE INDEX exi_order_updates_fact ON exi.order_updates USING btree (fact_sha256) WHERE (fact_sha256 IS NOT NULL);


--
-- Name: exi_orders_client_identity; Type: INDEX; Schema: exi; Owner: -
--

CREATE UNIQUE INDEX exi_orders_client_identity ON exi.orders USING btree (venue, account_uid, wallet, venue_symbol, client_order_id) WHERE ((client_order_id IS NOT NULL) AND client_order_id_unique);


--
-- Name: exi_orders_exchange_identity; Type: INDEX; Schema: exi; Owner: -
--

CREATE UNIQUE INDEX exi_orders_exchange_identity ON exi.orders USING btree (venue, account_uid, wallet, venue_symbol, exchange_order_id) WHERE (exchange_order_id IS NOT NULL);


--
-- Name: exi_venue_credentials_active_account; Type: INDEX; Schema: exi; Owner: -
--

CREATE UNIQUE INDEX exi_venue_credentials_active_account ON exi.venue_credentials USING btree (venue, account_uid) WHERE (retired_at IS NULL);


--
-- PostgreSQL database dump complete
--

