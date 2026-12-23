-- The rest of this transaction records no undo.
SELECT set_config('names.undo', 'off', true)
