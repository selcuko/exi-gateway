-- EXI's baseline: every table of the exi schema, its constraints and indexes.
-- It runs inside the migration transaction after the schema exists, and only
-- when the schema holds no object. Exact amounts are canonical decimal text.

CREATE TABLE exi.account_corrections (
    venue text NOT NULL,
    account_uid text NOT NULL,
    wallet text NOT NULL,
    market_type text NOT NULL,
    instrument_id text NOT NULL,
    start_time timestamp with time zone NOT NULL,
    end_time_exclusive timestamp with time zone NOT NULL,
    corrected_at timestamp with time zone NOT NULL,
    CONSTRAINT account_corrections_pkey
        PRIMARY KEY (venue, account_uid, wallet, market_type, instrument_id),
    CONSTRAINT account_corrections_check CHECK (start_time < end_time_exclusive)
);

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
    observed_at timestamp with time zone NOT NULL,
    CONSTRAINT account_ledger_pkey
        PRIMARY KEY (venue, account_uid, wallet, native_kind, native_id)
);

COMMENT ON TABLE exi.account_ledger IS
    'Immutable venue ledger observations; exact signed asset amounts, with no inferred order, transfer or funding ownership';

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
    namespace text NOT NULL DEFAULT 'foreign',
    namespace_provenance text NOT NULL DEFAULT 'unproved',
    transact_time_ns numeric(39, 0),
    quote_quantity_origin text,
    is_maker_origin text,
    native_execution_type text,
    forced_cause text,
    position_side text,
    CONSTRAINT executions_forced_cause_check
        CHECK (forced_cause IN ('FORCED_EXECUTION_CAUSE_LIQUIDATION', 'FORCED_EXECUTION_CAUSE_ADL')),
    CONSTRAINT executions_is_maker_origin_check CHECK (is_maker_origin IN ('VENUE', 'DERIVED')),
    CONSTRAINT executions_position_side_check
        CHECK (position_side IN ('POSITION_SIDE_ONE_WAY', 'POSITION_SIDE_LONG', 'POSITION_SIDE_SHORT')),
    CONSTRAINT executions_quote_quantity_origin_check
        CHECK (quote_quantity_origin IN ('VENUE', 'DERIVED')),
    CONSTRAINT exi_executions_maker_origin CHECK (is_maker IS NOT NULL OR is_maker_origin IS NULL)
);

CREATE UNIQUE INDEX exi_executions_full_identity
    ON exi.executions (venue, account_uid, wallet, market_type, instrument_id, trade_id);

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
    namespace text NOT NULL DEFAULT 'foreign',
    namespace_provenance text NOT NULL DEFAULT 'unproved',
    funding_position_side text,
    funding_position_side_origin text,
    funding_position_quantity text,
    funding_side_rate text,
    funding_trade_price text,
    funding_native_side text,
    CONSTRAINT exi_movements_kind CHECK (kind IN (
        'TRANSFER', 'LOAN_MUTATION', 'FUNDING_INCOME', 'BORROW_INTEREST', 'EXTERNAL_TRANSFER'
    ))
);

CREATE UNIQUE INDEX exi_loan_transaction_identity
    ON exi.movements (venue, account_uid, wallet, venue_transaction_id)
    WHERE kind = 'LOAN_MUTATION' AND venue_transaction_id IS NOT NULL;

CREATE UNIQUE INDEX exi_movements_borrow_interest
    ON exi.movements (venue, account_uid, asset, COALESCE(isolated_venue_symbol, ''),
                      source_time, principal, interest)
    WHERE kind = 'BORROW_INTEREST';

CREATE UNIQUE INDEX exi_movements_caller_identity
    ON exi.movements (venue, account_uid, kind, command_id)
    WHERE command_id IS NOT NULL;

CREATE UNIQUE INDEX exi_movements_observed_external
    ON exi.movements (venue, account_uid, kind, asset, COALESCE(network, ''),
                      COALESCE(address, ''), source_time)
    WHERE kind = 'EXTERNAL_TRANSFER' AND exchange_transfer_id IS NULL;

CREATE UNIQUE INDEX exi_movements_source_transaction
    ON exi.movements (venue, account_uid, kind, venue_transaction_id)
    WHERE venue_transaction_id IS NOT NULL;

CREATE UNIQUE INDEX exi_movements_venue_reference
    ON exi.movements (venue, account_uid, exchange_transfer_id)
    WHERE exchange_transfer_id IS NOT NULL;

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
    source_time_ns numeric(30, 0),
    observed_at timestamp with time zone NOT NULL,
    namespace text NOT NULL,
    client_order_id text,
    exchange_order_id text,
    CONSTRAINT native_execution_entries_pkey PRIMARY KEY (
        venue, account_uid, wallet, market_type, instrument_id, entry_id, source_sha256
    ),
    CONSTRAINT native_execution_entries_entry_id_check CHECK (entry_id <> ''),
    CONSTRAINT native_execution_entries_native_kind_check CHECK (native_kind <> ''),
    CONSTRAINT native_execution_entries_source_sha256_check
        CHECK (source_sha256 ~ '^[0-9a-f]{64}$')
);

CREATE INDEX exi_native_execution_entries_window
    ON exi.native_execution_entries
    (venue, account_uid, wallet, market_type, instrument_id, source_time_ns);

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
    namespace text NOT NULL DEFAULT 'foreign',
    namespace_provenance text NOT NULL DEFAULT 'unproved',
    source_time_kind integer,
    fact_sha256 text,
    fact_bytes bytea,
    position_side_origin text
);

CREATE UNIQUE INDEX exi_order_updates_fact
    ON exi.order_updates (fact_sha256)
    WHERE fact_sha256 IS NOT NULL;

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
    namespace text NOT NULL DEFAULT 'foreign',
    namespace_provenance text NOT NULL DEFAULT 'unproved',
    source_time_kind integer,
    position_side_origin text,
    source_fact_sha256 text,
    client_order_id_unique boolean NOT NULL DEFAULT true,
    CONSTRAINT exi_orders_identity CHECK (client_order_id IS NOT NULL OR exchange_order_id IS NOT NULL),
    CONSTRAINT exi_orders_nonunique_label_identity
        CHECK (client_order_id_unique OR exchange_order_id IS NOT NULL),
    CONSTRAINT exi_orders_position_side_origin
        CHECK (position_side IS NOT NULL OR position_side_origin IS NULL),
    CONSTRAINT exi_orders_state CHECK (state IN ('LIVE', 'TERMINAL')),
    CONSTRAINT exi_orders_state_carries_reason
        CHECK ((state = 'TERMINAL') = (terminal_reason IS NOT NULL)),
    CONSTRAINT exi_orders_terminal_reason CHECK (
        terminal_reason IS NULL
        OR terminal_reason IN ('FILLED', 'CANCELED', 'REJECTED', 'EXPIRED')
    ),
    CONSTRAINT orders_position_side_origin_check CHECK (position_side_origin IN ('VENUE', 'DERIVED'))
);

CREATE UNIQUE INDEX exi_orders_client_identity
    ON exi.orders (venue, account_uid, wallet, venue_symbol, client_order_id)
    WHERE client_order_id IS NOT NULL AND client_order_id_unique;

CREATE UNIQUE INDEX exi_orders_exchange_identity
    ON exi.orders (venue, account_uid, wallet, venue_symbol, exchange_order_id)
    WHERE exchange_order_id IS NOT NULL;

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
    CONSTRAINT venue_credentials_pkey PRIMARY KEY (venue, generation),
    -- An active generation holds its key; a retired one holds no key material.
    CONSTRAINT venue_credentials_check CHECK (
        (retired_at IS NULL AND api_key IS NOT NULL AND api_secret IS NOT NULL)
        OR (
            retired_at IS NOT NULL AND api_key IS NULL AND api_secret IS NULL
            AND api_passphrase IS NULL AND futures_api_key IS NULL AND futures_api_secret IS NULL
        )
    ),
    CONSTRAINT venue_credentials_generation_check CHECK (generation > 0)
);

CREATE UNIQUE INDEX exi_venue_credentials_active_account
    ON exi.venue_credentials (venue, account_uid)
    WHERE retired_at IS NULL;
