package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"time"

	_ "github.com/lib/pq"
	"github.com/nats-io/nats.go"
)

type BankTransaksiEvent struct {
	TrxID          string `json:"trx_id"`
	NasabahID      int    `json:"nasabah_id"`
	RekeningID     int    `json:"rekening_id"`
	NomorRekening  string `json:"nomor_rekening"`
	CabangID       string `json:"cabang_id"`
	JenisTransaksi string `json:"jenis_transaksi"`
	JenisAkad      string `json:"jenis_akad"`
	Nominal        int64  `json:"nominal"`
	SaldoAkhir     int64  `json:"saldo_akhir"`
	Keterangan     string `json:"keterangan"`
	WaktuTrx       string `json:"waktu_trx"`
	OccurredAt     string `json:"occurred_at"`
	TraceID        string `json:"trace_id"`
	RequestID      string `json:"request_id"`
	SourceService  string `json:"source_service"`
}

type Notifikasi struct {
	ID            int       `json:"id"`
	TrxID         string    `json:"trx_id"`
	TraceID       string    `json:"trace_id"`
	NasabahID     int       `json:"nasabah_id"`
	NomorRekening string    `json:"nomor_rekening"`
	Judul         string    `json:"judul"`
	Pesan         string    `json:"pesan"`
	CreatedAt     time.Time `json:"created_at"`
}

var (
	db          *sql.DB
	nc          *nats.Conn
	logger      *slog.Logger
	serviceName = "notification-statement-service"
	nodeIP      = getEnv("NODE_IP", "100.78.127.102")
	natsURL     = getEnv("NATS_URL", "nats://100.73.190.30:4222")
)

func getEnv(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}

func genID(prefix string) string {
	b := make([]byte, 6)
	_, _ = rand.Read(b)
	return prefix + "-" + hex.EncodeToString(b)
}

func writeJSON(w http.ResponseWriter, code int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(data)
}

func startJetStreamConsumer() {
	for i := 1; i <= 15; i++ {
		var err error
		nc, err = nats.Connect(natsURL, nats.Timeout(3*time.Second))
		if err == nil {
			js, err := nc.JetStream()
			if err == nil {
				_, _ = js.AddStream(&nats.StreamConfig{
					Name:     "BANK",
					Subjects: []string{"bank.>"},
					Storage:  nats.FileStorage,
				})

				_, err = js.Subscribe("bank.transaksi.dibuat", func(msg *nats.Msg) {
					var ev BankTransaksiEvent
					if err := json.Unmarshal(msg.Data, &ev); err != nil {
						_ = msg.Ack()
						return
					}
					if ev.TraceID == "" {
						ev.TraceID = msg.Header.Get("X-Trace-ID")
					}

					waktu, err := time.Parse(time.RFC3339, ev.WaktuTrx)
					if err != nil {
						waktu = time.Now().UTC()
					}

					ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
					defer cancel()

					_, _ = db.ExecContext(ctx, `
						INSERT INTO mutasi_rekening (trx_id, trace_id, nasabah_id, rekening_id, nomor_rekening, cabang_id, jenis_transaksi, jenis_akad, nominal, saldo_akhir, keterangan, waktu_trx)
						VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
						ON CONFLICT (trx_id) DO NOTHING
					`, ev.TrxID, ev.TraceID, ev.NasabahID, ev.RekeningID, ev.NomorRekening, ev.CabangID, ev.JenisTransaksi, ev.JenisAkad, ev.Nominal, ev.SaldoAkhir, ev.Keterangan, waktu)

					judul := fmt.Sprintf("[%s] Transaksi %s", ev.JenisAkad, ev.JenisTransaksi)
					pesan := fmt.Sprintf("Rekening %s: %s sebesar Rp %d. Saldo akhir Rp %d. (%s)", ev.NomorRekening, ev.JenisTransaksi, ev.Nominal, ev.SaldoAkhir, ev.Keterangan)

					_, _ = db.ExecContext(ctx, `
						INSERT INTO notifikasi (trx_id, trace_id, nasabah_id, nomor_rekening, judul, pesan)
						VALUES ($1,$2,$3,$4,$5,$6)
						ON CONFLICT (trx_id) DO NOTHING
					`, ev.TrxID, ev.TraceID, ev.NasabahID, ev.NomorRekening, judul, pesan)

					logger.Info("nats_event_consumed",
						"service", serviceName,
						"node_ip", nodeIP,
						"trace_id", ev.TraceID,
						"trx_id", ev.TrxID,
						"jenis_transaksi", ev.JenisTransaksi,
						"nominal", ev.Nominal,
					)
					_ = msg.Ack()
				}, nats.Durable("statement-consumer-durable"), nats.ManualAck())

				if err == nil {
					logger.Info("jetstream_consumer_subscribed", "subject", "bank.transaksi.dibuat", "durable", "statement-consumer-durable")
					return
				}
			}
		}
		logger.Warn("waiting_for_nats_consumer", "attempt", i, "error", err)
		time.Sleep(2 * time.Second)
	}
}

func traceMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		traceID := r.Header.Get("X-Trace-ID")
		if traceID == "" {
			traceID = genID("trc")
		}
		w.Header().Set("X-Trace-ID", traceID)
		w.Header().Set("X-Upstream-Service", serviceName)
		next.ServeHTTP(w, r)
		logger.Info("http_request", "service", serviceName, "node_ip", nodeIP, "trace_id", traceID, "method", r.Method, "path", r.URL.Path, "duration_ms", time.Since(start).Milliseconds())
	})
}

func main() {
	logger = slog.New(slog.NewJSONHandler(os.Stdout, nil))
	dsn := fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=disable",
		getEnv("DB_HOST", "notification-db"), getEnv("DB_PORT", "5432"), getEnv("DB_USER", "postgres"), getEnv("DB_PASSWORD", "postgres"), getEnv("DB_NAME", "notification_db"))

	var err error
	for i := 1; i <= 15; i++ {
		db, err = sql.Open("postgres", dsn)
		if err == nil {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			err = db.PingContext(ctx)
			cancel()
			if err == nil {
				break
			}
		}
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		os.Exit(1)
	}

	go startJetStreamConsumer()

	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if db.PingContext(ctx) != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "unhealthy", "service": serviceName, "node": nodeIP})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "service": serviceName, "node": nodeIP, "nats_connected": nc != nil && nc.IsConnected()})
	})

	mux.HandleFunc("GET /api/statements/mutasi", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		rows, err := db.QueryContext(ctx, `
			SELECT trx_id, trace_id, nasabah_id, rekening_id, nomor_rekening, cabang_id, jenis_transaksi, jenis_akad, nominal, saldo_akhir, keterangan, waktu_trx
			FROM mutasi_rekening ORDER BY id DESC LIMIT 50
		`)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		defer rows.Close()
		list := []BankTransaksiEvent{}
		for rows.Next() {
			var e BankTransaksiEvent
			var wt time.Time
			if err := rows.Scan(&e.TrxID, &e.TraceID, &e.NasabahID, &e.RekeningID, &e.NomorRekening, &e.CabangID, &e.JenisTransaksi, &e.JenisAkad, &e.Nominal, &e.SaldoAkhir, &e.Keterangan, &wt); err == nil {
				e.WaktuTrx = wt.Format(time.RFC3339)
				list = append(list, e)
			}
		}
		writeJSON(w, http.StatusOK, list)
	})

	mux.HandleFunc("GET /api/statements/notifikasi", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		rows, err := db.QueryContext(ctx, `
			SELECT id, trx_id, trace_id, nasabah_id, nomor_rekening, judul, pesan, created_at
			FROM notifikasi ORDER BY id DESC LIMIT 50
		`)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		defer rows.Close()
		list := []Notifikasi{}
		for rows.Next() {
			var n Notifikasi
			if err := rows.Scan(&n.ID, &n.TrxID, &n.TraceID, &n.NasabahID, &n.NomorRekening, &n.Judul, &n.Pesan, &n.CreatedAt); err == nil {
				list = append(list, n)
			}
		}
		writeJSON(w, http.StatusOK, list)
	})

	port := getEnv("PORT", "8084")
	logger.Info("service_started", "service", serviceName, "port", port, "node_ip", nodeIP)
	if err := http.ListenAndServe(":"+port, traceMiddleware(mux)); err != nil {
		os.Exit(1)
	}
}
