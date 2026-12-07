CREATE TABLE IF NOT EXISTS mutasi_rekening (
    id SERIAL PRIMARY KEY,
    trx_id VARCHAR(60) UNIQUE NOT NULL,
    trace_id VARCHAR(80) NOT NULL,
    nasabah_id INT NOT NULL,
    rekening_id INT NOT NULL,
    nomor_rekening VARCHAR(20) NOT NULL,
    cabang_id VARCHAR(20) NOT NULL,
    jenis_transaksi VARCHAR(30) NOT NULL,
    jenis_akad VARCHAR(30) NOT NULL,
    nominal BIGINT NOT NULL,
    saldo_akhir BIGINT NOT NULL,
    keterangan TEXT NOT NULL,
    waktu_trx TIMESTAMPTZ NOT NULL
);

CREATE TABLE IF NOT EXISTS notifikasi (
    id SERIAL PRIMARY KEY,
    trx_id VARCHAR(60) UNIQUE NOT NULL,
    trace_id VARCHAR(80) NOT NULL,
    nasabah_id INT NOT NULL,
    nomor_rekening VARCHAR(20) NOT NULL,
    judul VARCHAR(120) NOT NULL,
    pesan TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);
