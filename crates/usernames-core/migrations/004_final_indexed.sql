-- Whether the chain's index holds every block up to its final block. A final
-- read answers a chain only then: a bind at or below `final_block` that the
-- cursor has not reached is not in the index yet, during catch-up, after a
-- rollback, or when the chain's finality tag runs ahead of the cursor.
-- Postgres's LEAST ignores NULL, so a NULL final block or cursor must read as
-- not indexed here, not as the other value.
ALTER TABLE names.chains
    ADD COLUMN final_indexed BOOLEAN NOT NULL GENERATED ALWAYS AS (
        final_block IS NOT NULL AND cursor IS NOT NULL AND cursor >= final_block
    ) STORED;
