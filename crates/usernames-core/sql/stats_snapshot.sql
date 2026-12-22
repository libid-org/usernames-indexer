-- One read-only snapshot for every number a stats, history or campaign
-- answer serves, and for a final read's rows with its lagging chains, so
-- they agree with each other whatever an indexer commits while they are
-- read.
BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY
