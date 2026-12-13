-- Least-privilege read access for analysts and downstream consumers (WhyDrop): gold only.
-- NOLOGIN group role; grant it to a login role, e.g.
--   CREATE ROLE whydrop LOGIN PASSWORD '...';  GRANT paylake_reader TO whydrop;
DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'paylake_reader') THEN
        CREATE ROLE paylake_reader NOLOGIN;
    END IF;
END $$;

GRANT USAGE ON SCHEMA gold TO paylake_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA gold TO paylake_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA gold GRANT SELECT ON TABLES TO paylake_reader;
