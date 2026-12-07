CREATE TABLE IF NOT EXISTS nasabah (
    id SERIAL PRIMARY KEY,
    nik VARCHAR(16) UNIQUE NOT NULL,
    nama_lengkap VARCHAR(120) NOT NULL,
    email VARCHAR(120) UNIQUE NOT NULL,
    password_hash VARCHAR(128) NOT NULL,
    cabang_id VARCHAR(20) NOT NULL DEFAULT 'CBG-BGR',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS rekening (
    id SERIAL PRIMARY KEY,
    nasabah_id INT NOT NULL REFERENCES nasabah(id),
    nomor_rekening VARCHAR(20) UNIQUE NOT NULL,
    jenis_akad VARCHAR(30) NOT NULL CHECK (jenis_akad IN ('Wadiah', 'Mudharabah', 'Murabahah', 'Ijarah', 'Musyarakah')),
    cabang_id VARCHAR(20) NOT NULL DEFAULT 'CBG-BGR',
    saldo BIGINT NOT NULL DEFAULT 0 CHECK (saldo >= 0),
    status VARCHAR(20) NOT NULL DEFAULT 'AKTIF',
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    idem_key VARCHAR(100) PRIMARY KEY,
    response_body TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- TABEL AUDIT TRAIL (APPEND-ONLY)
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

-- Perlindungan Append-Only (Trigger + RBAC Role)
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

GRANT CONNECT ON DATABASE account_db TO bank_app_user;
GRANT USAGE ON SCHEMA public TO bank_app_user;
GRANT SELECT, INSERT, UPDATE, DELETE ON nasabah, rekening, idempotency_keys TO bank_app_user;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO bank_app_user;
GRANT SELECT, INSERT ON audit_trail TO bank_app_user;
REVOKE UPDATE, DELETE, TRUNCATE ON audit_trail FROM bank_app_user;

-- Seed Data Awal
INSERT INTO nasabah (nik, nama_lengkap, email, password_hash, cabang_id)
VALUES
  ('3271010101010001', 'Ahmad Fauzan', 'ahmad@banksyariah.id', 'syariah123', 'CBG-BGR'),
  ('3171020202020002', 'Siti Aminah', 'siti@banksyariah.id', 'syariah123', 'CBG-JKT')
ON CONFLICT (email) DO NOTHING;

INSERT INTO rekening (nasabah_id, nomor_rekening, jenis_akad, cabang_id, saldo, status)
VALUES
  (1, '7001001001', 'Wadiah', 'CBG-BGR', 5000000, 'AKTIF'),
  (2, '7001001002', 'Mudharabah', 'CBG-JKT', 12500000, 'AKTIF')
ON CONFLICT (nomor_rekening) DO NOTHING;

INSERT INTO audit_trail (trace_id, service_name, actor_who, from_where, action, entity_type, entity_id, data_before, data_after, outcome, reason)
VALUES
  ('trc-seed-001', 'account-service', 'system-init', '100.73.190.30', 'SEED_REKENING', 'rekening', '7001001001', '{}'::jsonb, '{"saldo":5000000,"akad":"Wadiah"}'::jsonb, 'SUCCESS', 'Initial seed account');
