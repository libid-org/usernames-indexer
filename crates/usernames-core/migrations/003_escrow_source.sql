-- The escrow's deposit source and source fee, added in place to a database
-- 002 left.

-- The escrow's source fee recipient, read at `protocol_block` with the rest
-- of the protocol; each platform's source fee is in `platforms`.
ALTER TABLE names.chains
    ADD COLUMN source_fee_recipient BYTEA;

-- The recipient and the fees were never read: every protocol value is
-- withdrawn until the indexer reads them all, as after a change.
UPDATE names.chains
SET protocol_block = NULL, operation_domain = NULL, node_keyed = NULL, proof_verifier = NULL,
    bind_fee = NULL, share_bps = NULL, platforms = NULL;

ALTER TABLE names.events
    DROP CONSTRAINT events_kind_check,
    ADD CONSTRAINT events_kind_check CHECK (kind IN (
        'identity_bound', 'handle_revealed', 'handle_published', 'handle_retired',
        'handle_unpublished', 'proof_verifier_configured', 'ceremony_bound',
        'bind_fee_paid', 'deposited', 'forwarded', 'claimed', 'refunded',
        'referred', 'bind_fee_set', 'source_fee_set', 'source_fee_recipient_set'
    )),
    -- A `deposited` or `forwarded` row's source, as its log gave it: both
    -- NULL for none, `(0, 0)` in the log or a log from before the source.
    ADD COLUMN source_platform BYTEA,
    ADD COLUMN source_id       BYTEA,
    -- A `deposited` row's `fee` for its source, in the chain's own coin:
    -- 0 without a source, and for a log from before the fee.
    ADD COLUMN source_fee      NUMERIC(78,0);

UPDATE names.events SET source_fee = 0 WHERE kind = 'deposited';

-- Every `deposited` row has its fee, and no other row has one: a build
-- that leaves the column out fails its insert.
ALTER TABLE names.events
    ADD CONSTRAINT events_source_fee_check CHECK ((kind = 'deposited') = (source_fee IS NOT NULL));
