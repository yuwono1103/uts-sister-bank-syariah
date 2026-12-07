CREATE TABLE IF NOT EXISTS pembiayaan (
    id SERIAL PRIMARY KEY,
    kode_pembiayaan VARCHAR(50) UNIQUE NOT NULL,
    nasabah_id INT NOT NULL,
    rekening_id INT NOT NULL,
    nomor_rekening VARCHAR(20) NOT NULL,
    cabang_id VARCHAR(20) NOT NULL,
    jenis_akad VARCHAR(30) NOT NULL CHECK (jenis_akad IN ('Murabahah', 'Ijarah')),
    tujuan_pembiayaan VARCHAR(150) NOT NULL,
    pokok_pembiayaan BIGINT NOT NULL CHECK (pokok_pembiayaan > 0),
    margin_syariah BIGINT NOT NULL,
    total_kewajiban BIGINT NOT NULL,
    sisa_kewajiban BIGINT NOT NULL,
    tenor_bulan INT NOT NULL CHECK (tenor_bulan > 0),
    angsuran_per_bulan BIGINT NOT NULL,
    angsuran_terbayar INT NOT NULL DEFAULT 0,
    status VARCHAR(20) NOT NULL DEFAULT 'BERJALAN',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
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

GRANT CONNECT ON DATABASE financing_db TO bank_app_user;
GRANT USAGE ON SCHEMA public TO bank_app_user;
GRANT SELECT, INSERT, UPDATE, DELETE ON pembiayaan TO bank_app_user;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO bank_app_user;
GRANT SELECT, INSERT ON audit_trail TO bank_app_user;
REVOKE UPDATE, DELETE, TRUNCATE ON audit_trail FROM bank_app_user;
