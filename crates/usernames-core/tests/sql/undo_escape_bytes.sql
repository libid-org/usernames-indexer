-- Bytes written in the escape format by every new session of this database.
DO $$
BEGIN
    EXECUTE format('ALTER DATABASE %I SET bytea_output = escape', current_database());
END
$$
