-- The columns of names.$1 an insert must name: NOT NULL, with no default,
-- not an identity and not generated.
SELECT column_name::text
FROM information_schema.columns
WHERE table_schema = 'names'
  AND table_name = $1
  AND is_nullable = 'NO'
  AND column_default IS NULL
  AND is_identity = 'NO'
  AND is_generated = 'NEVER'
ORDER BY column_name
