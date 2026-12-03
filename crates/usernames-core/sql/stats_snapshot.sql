-- One read-only snapshot for every number a stats, history or campaign
-- answer serves, so they agree with each other whatever an indexer commits
-- while they are read.
BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY
