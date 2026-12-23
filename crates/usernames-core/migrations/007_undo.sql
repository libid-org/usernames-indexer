-- What each window's writes to the derived tables replaced, recorded by one
-- trigger in the window's own transaction, so that undoing the rows above a
-- block, newest first, gives back the rows as they stood at it.
--
-- The setting `names.undo` tells the trigger what to do. A window sets
-- `<chain>:<through>`, local to its transaction, and is recorded; one deep
-- below the head, and a write outside block order, sets `off`, and the
-- latter's writer drops the chain's undo itself. The indexer opens its
-- connections with `unset`, so a write that says neither is refused. A
-- connection without the setting is an indexer of an earlier release, or a
-- person: it is not recorded, and the next claim of the chain drops the undo
-- that an earlier release's writes left behind (`undo_writer`).

-- Every window holds its chain's row from its start. Taken first, this lock
-- waits for the open ones and lets no other start while the statements below
-- lock the tables a window writes one by one.
LOCK TABLE names.chains IN EXCLUSIVE MODE;

-- The writer generation that last claimed the chain and records its undo.
-- An indexer of an earlier release claims a chain by `writer` and leaves it.
ALTER TABLE names.chains
    ADD COLUMN undo_writer BIGINT;

-- One row per row written: its table, its primary key, and the row before
-- the write, or NULL when the write inserted it. `seq` is the order of the
-- writes.
CREATE TABLE names.undo (
    chain_id BIGINT   NOT NULL,
    through  BIGINT   NOT NULL,   -- the last block of the window that wrote
    seq      BIGINT   NOT NULL GENERATED ALWAYS AS IDENTITY,
    tbl      REGCLASS NOT NULL,
    key      JSONB    NOT NULL,
    before   JSONB,
    PRIMARY KEY (chain_id, through, seq)
);

-- One row per window that recorded, one that wrote nothing included: the
-- undo covers every block from `from_block` through `through`.
CREATE TABLE names.undo_windows (
    chain_id   BIGINT NOT NULL,
    through    BIGINT NOT NULL,
    from_block BIGINT NOT NULL CHECK (from_block >= 0),
    CHECK (through >= from_block),
    PRIMARY KEY (chain_id, through)
);

-- The trigger of every derived table; its arguments are the columns of the
-- table's primary key. It passes over the users across every chain: other
-- chains' folds write and count on the same rows, so putting one back would
-- take their writes with it.
CREATE FUNCTION names.record_undo() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    recording TEXT := current_setting('names.undo', true);
    image     JSONB;
    row_key   JSONB;
BEGIN
    IF recording IS NULL OR recording IN ('', 'off') THEN
        RETURN NULL;
    END IF;
    IF recording !~ '^[0-9]+:[0-9]+$' THEN
        RAISE EXCEPTION 'a write to %.% outside a window: names.undo is %',
            TG_TABLE_SCHEMA, TG_TABLE_NAME, recording;
    END IF;

    image := CASE TG_OP WHEN 'INSERT' THEN to_jsonb(NEW) ELSE to_jsonb(OLD) END;
    IF image ->> 'measure' = 'all_chains_users' THEN
        RETURN NULL;
    END IF;
    IF image ->> 'chain_id' <> split_part(recording, ':', 1) THEN
        RAISE EXCEPTION 'the window % wrote a row of chain % to %.%',
            recording, image ->> 'chain_id', TG_TABLE_SCHEMA, TG_TABLE_NAME;
    END IF;
    SELECT jsonb_object_agg(name, image -> name) INTO row_key
    FROM unnest(TG_ARGV) AS name;
    IF TG_OP = 'UPDATE' AND NOT to_jsonb(NEW) @> row_key THEN
        RAISE EXCEPTION 'an update moved the key % of %.%',
            row_key, TG_TABLE_SCHEMA, TG_TABLE_NAME;
    END IF;

    INSERT INTO names.undo (chain_id, through, tbl, key, before)
    VALUES (
        split_part(recording, ':', 1)::bigint,
        split_part(recording, ':', 2)::bigint,
        TG_RELID,
        row_key,
        CASE WHEN TG_OP <> 'INSERT' THEN image END
    );
    RETURN NULL;
END
$$;

CREATE TRIGGER undo_recorded
    AFTER INSERT OR UPDATE OR DELETE ON names.ids
    FOR EACH ROW EXECUTE FUNCTION names.record_undo('chain_id', 'id_node');
CREATE TRIGGER undo_recorded
    AFTER INSERT OR UPDATE OR DELETE ON names.handles
    FOR EACH ROW EXECUTE FUNCTION names.record_undo('chain_id', 'handle_node');
CREATE TRIGGER undo_recorded
    AFTER INSERT OR UPDATE OR DELETE ON names.handle_nodes
    FOR EACH ROW EXECUTE FUNCTION names.record_undo('chain_id', 'handle_node');
CREATE TRIGGER undo_recorded
    AFTER INSERT OR UPDATE OR DELETE ON names.published
    FOR EACH ROW EXECUTE FUNCTION names.record_undo('chain_id', 'owner');
CREATE TRIGGER undo_recorded
    AFTER INSERT OR UPDATE OR DELETE ON names.escrow_held
    FOR EACH ROW EXECUTE FUNCTION names.record_undo('chain_id', 'handle_node', 'token');
CREATE TRIGGER undo_recorded
    AFTER INSERT OR UPDATE OR DELETE ON names.escrow_refundable
    FOR EACH ROW EXECUTE FUNCTION names.record_undo('sender', 'chain_id', 'handle_node', 'token');
CREATE TRIGGER undo_recorded
    AFTER INSERT OR UPDATE OR DELETE ON names.address_events
    FOR EACH ROW EXECUTE FUNCTION names.record_undo(
        'chain_id', 'address', 'block_time', 'block_number', 'log_index');
CREATE TRIGGER undo_recorded
    AFTER INSERT OR UPDATE OR DELETE ON names.referrals
    FOR EACH ROW EXECUTE FUNCTION names.record_undo('chain_id', 'block_number', 'log_index');
CREATE TRIGGER undo_recorded
    AFTER INSERT OR UPDATE OR DELETE ON names.stats_counts
    FOR EACH ROW EXECUTE FUNCTION names.record_undo('chain_id', 'measure', 'day', 'key');
CREATE TRIGGER undo_recorded
    AFTER INSERT OR UPDATE OR DELETE ON names.stats_totals
    FOR EACH ROW EXECUTE FUNCTION names.record_undo('chain_id', 'measure', 'key');
CREATE TRIGGER undo_recorded
    AFTER INSERT OR UPDATE OR DELETE ON names.stats_wallet_days
    FOR EACH ROW EXECUTE FUNCTION names.record_undo('chain_id', 'measure', 'key', 'wallet', 'day');
CREATE TRIGGER undo_recorded
    AFTER INSERT OR UPDATE OR DELETE ON names.stats_firsts
    FOR EACH ROW EXECUTE FUNCTION names.record_undo('chain_id', 'measure', 'key', 'wallet');
