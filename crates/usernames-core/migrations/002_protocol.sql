-- What each chain's contracts answer about binding on it, read from their own
-- views at `protocol_block` whenever a watched contract logs an event that can
-- change one: the registry's operation domain and node keying, the splitter's
-- share (beside `bind_fee`, its fee), and per platform the verifier, its quote,
-- its proof lifetime, its Notary Service with that service's fee, and its JWT
-- root list. `proof_verifier` and `bind_fee` are written with them. Nullable
-- and added in place, so a database from `001` keeps its rows and the
-- indexer's first window fills them.
ALTER TABLE names.chains
    ADD COLUMN protocol_block   BIGINT CHECK (protocol_block >= 0),
    ADD COLUMN operation_domain BYTEA,
    ADD COLUMN node_keyed       BOOLEAN,
    ADD COLUMN share_bps        INTEGER CHECK (share_bps BETWEEN 0 AND 65535),
    ADD COLUMN platforms        JSONB;
