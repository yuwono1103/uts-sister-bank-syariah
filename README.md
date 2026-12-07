# UTS Sistem Terdistribusi — Microservices Bank Syariah (3 Node Tailscale)

Sistem perbankan syariah berbasis arsitektur **microservices terdistribusi lintas 3 node fisik** melalui jaringan overlay **Tailscale**, dilengkapi *end-to-end traceability* (`trace_id`), *append-only audit trail* (RBAC + Trigger PostgreSQL), komunikasi *event-driven* **NATS JetStream**, dan ketahanan (*timeout*, *idempotent retry with backoff*, `/healthz`).

## Pembagian Node Fisik
- **Node A (`100.73.190.30`):** `frontend` (`:3000`), `api-gateway` (`:8088`), `account-service` (`:8081`), `account-db`, `nats` (`:4222`, Stream `BANK`)
- **Node B (`100.78.127.102`):** `transaction-service` (`:8082`), `transaction-db`, `notification-statement-service` (`:8084`), `notification-db`
- **Node C (`100.83.153.96`):** `financing-service` (`:8083`), `financing-db`

## Cara Menjalankan (1 Perintah per Node)
1. **Pada Node A (`100.73.190.30`):**
       cp docker-compose.node-a.yml docker-compose.yml && docker compose up -d --build
2. **Pada Node B (`100.78.127.102`):**
       cp docker-compose.node-b.yml docker-compose.yml && docker compose up -d --build
3. **Pada Node C (`100.83.153.96`):**
       cp docker-compose.node-c.yml docker-compose.yml && docker compose up -d --build

## Pembagian Kerja Kelompok 8
- **Muhammad Shaadam Haidar Yuwono (NIM: 241552010005):** Perancangan arsitektur 3-node Tailscale, implementasi API Gateway Nginx, `account-service`, NATS JetStream broker, Frontend Next.js, konfigurasi Node A & Node B (PC Lab Debian 13), penyusunan laporan PDF, dan penulisan paper IEEE Access.
- **Muhammad Labib (NIM: 241552010009):** Implementasi `financing-service` (akad Murabahah & Ijarah), konfigurasi infrastruktur Node C (`100.83.153.96`), pengujian alur pembiayaan lintas node, verifikasi *traceability* log, dan pengujian skenario *one-service-down*.
