-- The client-order-ID prefixes consumers register. Removing a prefix deletes
-- its row; the record keeps the attribution history.

CREATE TABLE exi.namespace_prefixes (
    venue text NOT NULL,
    prefix text NOT NULL,
    namespace text NOT NULL,
    CONSTRAINT namespace_prefixes_pkey PRIMARY KEY (venue, prefix),
    CONSTRAINT namespace_prefixes_prefix_check CHECK (prefix <> ''),
    CONSTRAINT namespace_prefixes_namespace_check CHECK (namespace <> 'foreign')
);

COMMENT ON TABLE exi.namespace_prefixes IS
    'Client-order-ID prefixes consumers registered: each prefix at a venue and the namespace that holds it';
