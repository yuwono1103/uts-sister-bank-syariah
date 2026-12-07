CREATE TABLE IF NOT EXISTS transaksi (
    id SERIAL PRIMARY KEY,
    trx_id VARCHAR(60) UNIQUE NOT NULL,
    trace_id VARCHAR(80) NOT NULL,
    nasabah_id INT NOT NULL,
    rekening_id INT NOT NULL,
    nomor_rekening VARCHAR(20) NOT NULL,
    cabang_id VARCHAR(20) NOT NULL,
    jenis_transaksi VARCHAR(30) NOT NULL,
    jenis_akad VARCHAR(30) NOT NULL,
    nominal BIGINT NOT NULL CHECK (nominal > 0),
    saldo_akhir BIGINT NOT NULL,
    keterangan TEXT DEFAULT '',
    waktu_trx TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS audit_trail (
    audit_id BIGSERIAL PRIMARY KEY,
    trace_id VARCHAR(80) NOT NULL,
    service_name VARCHAR(50) NOT NULL,
    actor_who VARCHAR(120) NOT NULL,
    when_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    from_where VARCHAR(100) NOT NULL,
    action VARCHAR(60) NOT NULL,
    entity_type VARCHAR(40) NOT NULL,
    entity_id VARCHAR(60) NOT NULL,
    data_before JSONB,
    data_after JSONB,
    outcome VARCHAR(20) NOT NULL,
    reason TEXT DEFAULT ''
);

CREATE OR REPLACE FUNCTION prevent_audit_modification()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'APPEND-ONLY VIOLATION: audit_trail cannot be updated or deleted';
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_audit_append_only ON audit_trail;
CREATE TRIGGER trg_audit_append_only
BEFORE UPDATE OR DELETE ON audit_trail
FOR EACH ROW EXECUTE FUNCTION prevent_audit_modification();

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_roles WHERE rolname = 'bank_app_user') THEN
        CREATE ROLE bank_app_user LOGIN PASSWORD 'bank_app_pass';
    END IF;
END $$;

GRANT CONNECT ON DATABASE transaction_db TO bank_app_user;
GRANT USAGE ON SCHEMA public TO bank_app_user;
GRANT SELECT, INSERT, UPDATE, DELETE ON transaksi TO bank_app_user;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO bank_app_user;
GRANT SELECT, INSERT ON audit_trail TO bank_app_user;
REVOKE UPDATE, DELETE, TRUNCATE ON audit_trail FROM bank_app_user;
