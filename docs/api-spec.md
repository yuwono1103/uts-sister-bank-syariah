# Spesifikasi REST API — Bank Syariah Microservices

| Service | Node & Port | Method & Endpoint | Fungsi |
| :--- | :--- | :--- | :--- |
| **API Gateway** | Node A `:8088` | `GET /healthz` | Healthcheck gateway & injeksi `X-Trace-ID` |
| **Account Service** | Node A `:8081` | `POST /api/accounts/register` | Registrasi nasabah & pembukaan rekening akad syariah |
| **Account Service** | Node A `:8081` | `POST /api/accounts/login` | Autentikasi nasabah (pencatatan audit `SUCCESS`/`FAILED`) |
| **Account Service** | Node A `:8081` | `GET /api/accounts/rekening` | Daftar rekening & saldo aktif |
| **Account Service** | Node A `:8081` | `POST /internal/rekening/{id}/adjust` | Penyesuaian saldo idempoten (`Idempotency-Key`) |
| **Transaction Service** | Node B `:8082` | `POST /api/transactions/setor` | Setor tunai + publish event `bank.transaksi.dibuat` |
| **Transaction Service** | Node B `:8082` | `POST /api/transactions/tarik` | Tarik tunai + publish event `bank.transaksi.dibuat` |
| **Transaction Service** | Node B `:8082` | `POST /api/transactions/transfer` | Transfer antar rekening dengan *compensating refund* |
| **Financing Service** | Node C `:8083` | `POST /api/financing/ajukan` | Pengajuan & pencairan pembiayaan `Murabahah` / `Ijarah` |
| **Financing Service** | Node C `:8083` | `POST /api/financing/{id}/angsuran` | Pembayaran cicilan bulanan + publish event NATS |
| **Notification Service** | Node B `:8084` | `GET /api/statements/mutasi` | Riwayat mutasi rekening dari JetStream consumer |
| **Notification Service** | Node B `:8084` | `GET /api/statements/notifikasi` | Notifikasi nasabah asinkron dari NATS JetStream |
