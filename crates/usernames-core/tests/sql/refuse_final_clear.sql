-- Chain 43237's final block cannot be cleared, as when the write fails:
-- `a_failed_withdrawal_is_retried_by_a_lagging_poll` in indexer_loop.rs.
DROP TRIGGER IF EXISTS refuse_final_clear_43237 ON names.chains;
CREATE OR REPLACE FUNCTION names.refuse_final_clear() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'the final block of chain % cannot be cleared', NEW.chain_id;
END
$$;
CREATE TRIGGER refuse_final_clear_43237
BEFORE UPDATE OF final_block ON names.chains
FOR EACH ROW
WHEN (NEW.chain_id = 43237 AND NEW.final_block IS NULL AND OLD.final_block IS NOT NULL)
EXECUTE FUNCTION names.refuse_final_clear();
