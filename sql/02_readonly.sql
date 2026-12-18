-- Security: user database READ-ONLY untuk Grafana dan REST API (prinsip least privilege).
-- Dijalankan otomatis oleh service db-init setiap kali stack dinyalakan (aman diulang).
-- Variabel :ro_user, :ro_pass, :db, :owner dikirim dari .env.

SELECT format('CREATE ROLE %I LOGIN', :'ro_user')
WHERE NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = :'ro_user') \gexec

ALTER ROLE :"ro_user" WITH LOGIN PASSWORD :'ro_pass';

GRANT CONNECT ON DATABASE :"db" TO :"ro_user";
GRANT USAGE ON SCHEMA public TO :"ro_user";
GRANT SELECT ON ALL TABLES IN SCHEMA public TO :"ro_user";

-- Tabel yang dibuat belakangan (mis. batch_quality_report oleh Airflow) otomatis ikut bisa dibaca
ALTER DEFAULT PRIVILEGES FOR ROLE :"owner" IN SCHEMA public GRANT SELECT ON TABLES TO :"ro_user";

-- Pastikan user ini TIDAK bisa mengubah data
REVOKE INSERT, UPDATE, DELETE, TRUNCATE ON ALL TABLES IN SCHEMA public FROM :"ro_user";
