-- The rest of this transaction is the window $1, `<chain>:<through>`.
SELECT set_config('names.undo', $1, true)
