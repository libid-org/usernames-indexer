-- Lifts `refuse_final_clear.sql`.
DROP TRIGGER IF EXISTS refuse_final_clear_43237 ON names.chains;
DROP FUNCTION IF EXISTS names.refuse_final_clear();
