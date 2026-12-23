-- The tables of the schema whose writes the trigger records.
SELECT c.relname::text
FROM pg_trigger t JOIN pg_class c ON c.oid = t.tgrelid
WHERE t.tgname = 'undo_recorded' AND c.relnamespace = 'names'::regnamespace
ORDER BY 1
