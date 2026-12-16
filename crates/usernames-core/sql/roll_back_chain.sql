-- Chain $1 rolled back to block $2: its journal and kept hashes above it,
-- and every projection, which the journal that remains rebuilds in the same
-- transaction, but the handle nodes a reveal that remains disclosed, whose
-- text the journal does not hold. The stats rollups go after the rebuild
-- (stats_clear.sql). A final block above the target goes too: the
-- target is not final under a tag that fell below it, and the next window
-- stores the node's value.
WITH events AS (DELETE FROM names.events WHERE chain_id = $1 AND block_number > $2),
     blocks AS (DELETE FROM names.blocks WHERE chain_id = $1 AND block_number > $2),
     ids AS (DELETE FROM names.ids WHERE chain_id = $1),
     handles AS (DELETE FROM names.handles WHERE chain_id = $1),
     published AS (DELETE FROM names.published WHERE chain_id = $1),
     escrow_held AS (DELETE FROM names.escrow_held WHERE chain_id = $1),
     escrow_refundable AS (DELETE FROM names.escrow_refundable WHERE chain_id = $1),
     address_events AS (DELETE FROM names.address_events WHERE chain_id = $1),
     -- A node keeps its text while a reveal at or below the fork remains;
     -- the rebuild writes every other node back from the journal, textless.
     handle_nodes AS (
         DELETE FROM names.handle_nodes AS node
         WHERE node.chain_id = $1
           AND NOT EXISTS (
               SELECT 1 FROM names.events AS event
               WHERE event.handle_node = node.handle_node
                 AND event.chain_id = $1
                 AND event.kind = 'handle_revealed'
                 AND event.block_number <= $2)),
     referrals AS (DELETE FROM names.referrals WHERE chain_id = $1),
     final AS (
         UPDATE names.chains SET final_block = NULL
         WHERE chain_id = $1 AND final_block > $2)
SELECT 1
