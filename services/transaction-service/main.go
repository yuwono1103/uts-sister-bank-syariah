package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"time"

	_ "github.com/lib/pq"
	"github.com/nats-io/nats.go"
)

type RekeningDTO struct {
	ID            int    `json:"id"`
	NasabahID     int    `json:"nasabah_id"`
	NamaNasabah   string `json:"nama_nasabah"`
	NomorRekening string `json:"nomor_rekening"`
	JenisAkad     string `json:"jenis_akad"`
	CabangID      string `json:"cabang_id"`
	Saldo         int64  `json:"saldo"`
	Status        string `json:"status"`
}

// Payload NATS kompatibel penuh dengan pipeline Bronze-Silver-Gold DE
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

type Transaksi struct {
	ID             int       `json:"id"`
	TrxID          string    `json:"trx_id"`
	TraceID        string    `json:"trace_id"`
	NasabahID      int       `json:"nasabah_id"`
	RekeningID     int       `json:"rekening_id"`
	NomorRekening  string    `json:"nomor_rekening"`
	CabangID       string    `json:"cabang_id"`
	JenisTransaksi string    `json:"jenis_transaksi"`
	JenisAkad      string    `json:"jenis_akad"`
	Nominal        int64     `json:"nominal"`
	SaldoAkhir     int64     `json:"saldo_akhir"`
	Keterangan     string    `json:"keterangan"`
	WaktuTrx       time.Time `json:"waktu_trx"`
}

type AuditRecord struct {
	AuditID    int64           `json:"audit_id"`
	TraceID    string          `json:"trace_id"`
	Service    string          `json:"service_name"`
	ActorWho   string          `json:"actor_who"`
	WhenAt     time.Time       `json:"when_at"`
	FromWhere  string          `json:"from_where"`
	Action     string          `json:"action"`
	EntityType string          `json:"entity_type"`
	EntityID   string          `json:"entity_id"`
	DataBefore json.RawMessage `json:"data_before"`
	DataAfter  json.RawMessage `json:"data_after"`
	Outcome    string          `json:"outcome"`
	Reason     string          `json:"reason"`
}

var (
	db             *sql.DB
	js             nats.JetStreamContext
	nc             *nats.Conn
	logger         *slog.Logger
	serviceName    = "transaction-service"
	nodeIP         = getEnv("NODE_IP", "100.78.127.102")
	accountBaseURL = getEnv("ACCOUNT_SERVICE_URL", "http://100.73.190.30:8081")
	natsURL        = getEnv("NATS_URL", "nats://100.73.190.30:4222")
	httpClient     = &http.Client{Timeout: 3 * time.Second}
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

// Retry dengan exponential backoff khusus operasi idempoten (GET & POST ber-Idempotency-Key)
func doIdempotentRequest(ctx context.Context, method, url, traceID, reqID, idemKey string, bodyBytes []byte) (int, []byte, error) {
	var lastErr error
	backoff := 150 * time.Millisecond

	for attempt := 1; attempt <= 3; attempt++ {
		callCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
		var bodyReader io.Reader
		if bodyBytes != nil {
			bodyReader = bytes.NewReader(bodyBytes)
		}
		req, err := http.NewRequestWithContext(callCtx, method, url, bodyReader)
		if err != nil {
			cancel()
			return 0, nil, err
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("X-Trace-ID", traceID)
		req.Header.Set("X-Request-ID", reqID)
		if idemKey != "" {
			req.Header.Set("Idempotency-Key", idemKey)
		}

		resp, err := httpClient.Do(req)
		if err == nil {
			respData, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			cancel()
			if resp.StatusCode < 500 {
				return resp.StatusCode, respData, nil
			}
			lastErr = fmt.Errorf("upstream 5xx status %d", resp.StatusCode)
		} else {
			cancel()
			lastErr = err
		}

		logger.Warn("idempotent_call_retry", "service", serviceName, "trace_id", traceID, "attempt", attempt, "url", url, "error", lastErr.Error())
		if attempt < 3 {
			time.Sleep(backoff)
			backoff *= 2
		}
	}
	return 0, nil, lastErr
}

func recordAudit(ctx context.Context, traceID, actor, fromWhere, action, entityType, entityID string, beforeObj, afterObj any, outcome, reason string) {
	bBefore, _ := json.Marshal(beforeObj)
	bAfter, _ := json.Marshal(afterObj)
	if len(bBefore) == 0 {
		bBefore = []byte("{}")
	}
	if len(bAfter) == 0 {
		bAfter = []byte("{}")
	}
	qCtx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()

	_, err := db.ExecContext(qCtx, `
		INSERT INTO audit_trail (trace_id, service_name, actor_who, from_where, action, entity_type, entity_id, data_before, data_after, outcome, reason)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9::jsonb, $10, $11)
	`, traceID, serviceName, actor, fromWhere, action, entityType, entityID, string(bBefore), string(bAfter), outcome, reason)
	if err != nil {
		logger.Error("audit_insert_failed", "trace_id", traceID, "error", err.Error())
	}
}

func publishTransaksiEvent(ev BankTransaksiEvent) {
	if js == nil {
		logger.Warn("nats_unavailable_degraded_mode", "trace_id", ev.TraceID, "trx_id", ev.TrxID)
		return
	}
	payload, _ := json.Marshal(ev)
	msg := &nats.Msg{
		Subject: "bank.transaksi.dibuat",
		Data:    payload,
		Header:  nats.Header{},
	}
	msg.Header.Set("X-Trace-ID", ev.TraceID)
	msg.Header.Set("Nats-Msg-Id", ev.TrxID)

	ack, err := js.PublishMsg(msg)
	if err != nil {
		logger.Error("nats_publish_failed", "trace_id", ev.TraceID, "trx_id", ev.TrxID, "error", err.Error())
		return
	}
	logger.Info("nats_event_published", "service", serviceName, "trace_id", ev.TraceID, "trx_id", ev.TrxID, "stream", ack.Stream, "seq", ack.Sequence)
}

func traceMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		traceID := r.Header.Get("X-Trace-ID")
		if traceID == "" {
			traceID = genID("trc")
		}
		reqID := r.Header.Get("X-Request-ID")
		if reqID == "" {
			reqID = genID("req")
		}
		w.Header().Set("X-Trace-ID", traceID)
		w.Header().Set("X-Request-ID", reqID)
		w.Header().Set("X-Upstream-Service", serviceName)

		next.ServeHTTP(w, r)

		logger.Info("http_request",
			"service", serviceName,
			"node_ip", nodeIP,
			"trace_id", traceID,
			"request_id", reqID,
			"method", r.Method,
			"path", r.URL.Path,
			"duration_ms", time.Since(start).Milliseconds(),
		)
	})
}

func initNATS() {
	var err error
	for i := 1; i <= 10; i++ {
		nc, err = nats.Connect(natsURL, nats.Timeout(3*time.Second))
		if err == nil {
			js, err = nc.JetStream()
			if err == nil {
				_, _ = js.AddStream(&nats.StreamConfig{
					Name:     "BANK",
					Subjects: []string{"bank.>"},
					Storage:  nats.FileStorage,
				})
				logger.Info("nats_jetstream_ready", "url", natsURL, "stream", "BANK")
				return
			}
		}
		logger.Warn("waiting_for_nats", "attempt", i, "error", err)
		time.Sleep(2 * time.Second)
	}
}

func main() {
	logger = slog.New(slog.NewJSONHandler(os.Stdout, nil))

	dsn := fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=disable",
		getEnv("DB_HOST", "transaction-db"),
		getEnv("DB_PORT", "5432"),
		getEnv("DB_USER", "bank_app_user"),
		getEnv("DB_PASSWORD", "bank_app_pass"),
		getEnv("DB_NAME", "transaction_db"),
	)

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
		logger.Warn("waiting_for_db", "service", serviceName, "attempt", i, "error", err)
		time.Sleep(2 * time.Second)
	}
	if err != nil {
		logger.Error("db_connect_fatal", "error", err.Error())
		os.Exit(1)
	}

	go initNATS()

	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		dbOK := db.PingContext(ctx) == nil
		natsOK := nc != nil && nc.IsConnected()
		if !dbOK {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "unhealthy", "service": serviceName, "node": nodeIP, "db": "disconnected", "nats": natsOK})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "service": serviceName, "node": nodeIP, "db": "connected", "nats_connected": natsOK})
	})

	// Helper untuk Setor & Tarik Tunai
	handleSingleLeg := func(jenis string, isDebit bool) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			traceID := w.Header().Get("X-Trace-ID")
			reqID := w.Header().Get("X-Request-ID")
			idemKey := r.Header.Get("Idempotency-Key")
			if idemKey == "" {
				idemKey = genID("idem")
			}

			var req struct {
				RekeningID int    `json:"rekening_id"`
				Nominal    int64  `json:"nominal"`
				Keterangan string `json:"keterangan"`
			}
			if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Nominal <= 0 || req.RekeningID <= 0 {
				writeJSON(w, http.StatusBadRequest, map[string]string{"error": "rekening_id dan nominal (>0) wajib valid"})
				return
			}

			// 1. Ambil state sebelum transaksi (idempotent GET dengan retry)
			statusGet, rawBefore, err := doIdempotentRequest(r.Context(), "GET", fmt.Sprintf("%s/api/accounts/rekening/%d", accountBaseURL, req.RekeningID), traceID, reqID, "", nil)
			if err != nil || statusGet != http.StatusOK {
				writeJSON(w, http.StatusBadGateway, map[string]string{"error": "account-service tidak dapat dijangkau atau rekening tidak ada"})
				return
			}
			var rekBefore RekeningDTO
			_ = json.Unmarshal(rawBefore, &rekBefore)

			delta := req.Nominal
			if isDebit {
				delta = -req.Nominal
			}
			adjPayload, _ := json.Marshal(map[string]any{
				"delta":          delta,
				"source_service": serviceName,
				"reason":         jenis + ": " + req.Keterangan,
			})

			// 2. Panggil account-service di Node A dengan Idempotency-Key + Timeout + Retry
			statusAdj, rawAfter, err := doIdempotentRequest(r.Context(), "POST", fmt.Sprintf("%s/internal/rekening/%d/adjust", accountBaseURL, req.RekeningID), traceID, reqID, idemKey, adjPayload)
			if err != nil {
				recordAudit(r.Context(), traceID, rekBefore.NamaNasabah, r.RemoteAddr, jenis, "transaksi", strconv.Itoa(req.RekeningID),
					map[string]any{"saldo": rekBefore.Saldo}, map[string]any{"nominal": req.Nominal}, "FAILED", "account-service unreachable: "+err.Error())
				writeJSON(w, http.StatusBadGateway, map[string]string{"error": "gagal menghubungi account-service: " + err.Error()})
				return
			}
			if statusAdj != http.StatusOK {
				var errObj map[string]string
				_ = json.Unmarshal(rawAfter, &errObj)
				recordAudit(r.Context(), traceID, rekBefore.NamaNasabah, r.RemoteAddr, jenis, "transaksi", rekBefore.NomorRekening,
					map[string]any{"saldo": rekBefore.Saldo}, map[string]any{"nominal": req.Nominal}, "FAILED", errObj["error"])
				writeJSON(w, statusAdj, errObj)
				return
			}

			var rekAfter RekeningDTO
			_ = json.Unmarshal(rawAfter, &rekAfter)

			trxID := genID("TRX")
			now := time.Now().UTC()
			if req.Keterangan == "" {
				req.Keterangan = jenis + " via layanan syariah"
			}

			qCtx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
			defer cancel()
			_, err = db.ExecContext(qCtx, `
				INSERT INTO transaksi (trx_id, trace_id, nasabah_id, rekening_id, nomor_rekening, cabang_id, jenis_transaksi, jenis_akad, nominal, saldo_akhir, keterangan, waktu_trx)
				VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12)
			`, trxID, traceID, rekAfter.NasabahID, rekAfter.ID, rekAfter.NomorRekening, rekAfter.CabangID, jenis, rekAfter.JenisAkad, req.Nominal, rekAfter.Saldo, req.Keterangan, now)
			if err != nil {
				writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "gagal simpan transaksi: " + err.Error()})
				return
			}

			recordAudit(r.Context(), traceID, rekBefore.NamaNasabah, r.RemoteAddr, jenis, "transaksi", trxID,
				map[string]any{"nomor_rekening": rekBefore.NomorRekening, "saldo": rekBefore.Saldo},
				map[string]any{"trx_id": trxID, "nominal": req.Nominal, "saldo_akhir": rekAfter.Saldo},
				"SUCCESS", req.Keterangan)

			ev := BankTransaksiEvent{
				TrxID:          trxID,
				NasabahID:      rekAfter.NasabahID,
				RekeningID:     rekAfter.ID,
				NomorRekening:  rekAfter.NomorRekening,
				CabangID:       rekAfter.CabangID,
				JenisTransaksi: jenis,
				JenisAkad:      rekAfter.JenisAkad,
				Nominal:        req.Nominal,
				SaldoAkhir:     rekAfter.Saldo,
				Keterangan:     req.Keterangan,
				WaktuTrx:       now.Format(time.RFC3339),
				OccurredAt:     now.Format(time.RFC3339),
				TraceID:        traceID,
				RequestID:      reqID,
				SourceService:  serviceName,
			}
			publishTransaksiEvent(ev)

			writeJSON(w, http.StatusCreated, map[string]any{
				"message":   jenis + " berhasil",
				"trace_id":  traceID,
				"transaksi": ev,
			})
		}
	}

	mux.HandleFunc("POST /api/transactions/setor", handleSingleLeg("SETOR_TUNAI", false))
	mux.HandleFunc("POST /api/transactions/tarik", handleSingleLeg("TARIK_TUNAI", true))

	// Transfer Antar Rekening (Debit Pengirim + Kredit Penerima + Compensating Refund)
	mux.HandleFunc("POST /api/transactions/transfer", func(w http.ResponseWriter, r *http.Request) {
		traceID := w.Header().Get("X-Trace-ID")
		reqID := w.Header().Get("X-Request-ID")
		idemKey := r.Header.Get("Idempotency-Key")
		if idemKey == "" {
			idemKey = genID("idem-trf")
		}

		var req struct {
			RekeningAsalID   int    `json:"rekening_asal_id"`
			RekeningTujuanID int    `json:"rekening_tujuan_id"`
			Nominal          int64  `json:"nominal"`
			Keterangan       string `json:"keterangan"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Nominal <= 0 || req.RekeningAsalID == req.RekeningTujuanID {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "rekening asal/tujuan harus berbeda dan nominal > 0"})
			return
		}

		// 1. Debit rekening asal
		debitBody, _ := json.Marshal(map[string]any{"delta": -req.Nominal, "source_service": serviceName, "reason": "Transfer keluar"})
		stDebit, rawAsal, err := doIdempotentRequest(r.Context(), "POST", fmt.Sprintf("%s/internal/rekening/%d/adjust", accountBaseURL, req.RekeningAsalID), traceID, reqID, idemKey+"-debit", debitBody)
		if err != nil || stDebit != http.StatusOK {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "gagal debit rekening asal (saldo tidak cukup atau node tidak aktif)"})
			return
		}
		var rekAsal RekeningDTO
		_ = json.Unmarshal(rawAsal, &rekAsal)

		// 2. Kredit rekening tujuan
		creditBody, _ := json.Marshal(map[string]any{"delta": req.Nominal, "source_service": serviceName, "reason": "Transfer masuk"})
		stCredit, rawTujuan, err := doIdempotentRequest(r.Context(), "POST", fmt.Sprintf("%s/internal/rekening/%d/adjust", accountBaseURL, req.RekeningTujuanID), traceID, reqID, idemKey+"-credit", creditBody)
		if err != nil || stCredit != http.StatusOK {
			// Compensating transaction: kembalikan saldo pengirim
			refundBody, _ := json.Marshal(map[string]any{"delta": req.Nominal, "source_service": serviceName, "reason": "Compensating refund transfer gagal"})
			_, _, _ = doIdempotentRequest(r.Context(), "POST", fmt.Sprintf("%s/internal/rekening/%d/adjust", accountBaseURL, req.RekeningAsalID), traceID, reqID, idemKey+"-refund", refundBody)
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "rekening tujuan tidak valid, saldo pengirim telah dikembalikan otomatis"})
			return
		}
		var rekTujuan RekeningDTO
		_ = json.Unmarshal(rawTujuan, &rekTujuan)

		now := time.Now().UTC()
		trxOutID := genID("TRX-OUT")
		trxInID := genID("TRX-IN")
		ket := req.Keterangan
		if ket == "" {
			ket = fmt.Sprintf("Transfer ke %s (%s)", rekTujuan.NomorRekening, rekTujuan.NamaNasabah)
		}

		qCtx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		_, _ = db.ExecContext(qCtx, `
			INSERT INTO transaksi (trx_id, trace_id, nasabah_id, rekening_id, nomor_rekening, cabang_id, jenis_transaksi, jenis_akad, nominal, saldo_akhir, keterangan, waktu_trx)
			VALUES ($1,$2,$3,$4,$5,$6,'TRANSFER_KELUAR',$7,$8,$9,$10,$11),
			       ($12,$2,$13,$14,$15,$16,'TRANSFER_MASUK',$17,$8,$18,$19,$11)
		`, trxOutID, traceID, rekAsal.NasabahID, rekAsal.ID, rekAsal.NomorRekening, rekAsal.CabangID, rekAsal.JenisAkad, req.Nominal, rekAsal.Saldo, ket, now,
			trxInID, rekTujuan.NasabahID, rekTujuan.ID, rekTujuan.NomorRekening, rekTujuan.CabangID, rekTujuan.JenisAkad, rekTujuan.Saldo, "Transfer dari "+rekAsal.NomorRekening)

		recordAudit(r.Context(), traceID, rekAsal.NamaNasabah, r.RemoteAddr, "TRANSFER", "transaksi", trxOutID,
			map[string]any{"asal": rekAsal.NomorRekening, "tujuan": rekTujuan.NomorRekening},
			map[string]any{"nominal": req.Nominal, "saldo_asal_akhir": rekAsal.Saldo, "saldo_tujuan_akhir": rekTujuan.Saldo},
			"SUCCESS", ket)

		evOut := BankTransaksiEvent{
			TrxID: trxOutID, NasabahID: rekAsal.NasabahID, RekeningID: rekAsal.ID, NomorRekening: rekAsal.NomorRekening,
			CabangID: rekAsal.CabangID, JenisTransaksi: "TRANSFER_KELUAR", JenisAkad: rekAsal.JenisAkad,
			Nominal: req.Nominal, SaldoAkhir: rekAsal.Saldo, Keterangan: ket,
			WaktuTrx: now.Format(time.RFC3339), OccurredAt: now.Format(time.RFC3339), TraceID: traceID, RequestID: reqID, SourceService: serviceName,
		}
		evIn := BankTransaksiEvent{
			TrxID: trxInID, NasabahID: rekTujuan.NasabahID, RekeningID: rekTujuan.ID, NomorRekening: rekTujuan.NomorRekening,
			CabangID: rekTujuan.CabangID, JenisTransaksi: "TRANSFER_MASUK", JenisAkad: rekTujuan.JenisAkad,
			Nominal: req.Nominal, SaldoAkhir: rekTujuan.Saldo, Keterangan: "Transfer dari " + rekAsal.NomorRekening,
			WaktuTrx: now.Format(time.RFC3339), OccurredAt: now.Format(time.RFC3339), TraceID: traceID, RequestID: reqID, SourceService: serviceName,
		}
		publishTransaksiEvent(evOut)
		publishTransaksiEvent(evIn)

		writeJSON(w, http.StatusCreated, map[string]any{
			"message":   "Transfer berhasil",
			"trace_id":  traceID,
			"transaksi": evOut,
		})
	})

	mux.HandleFunc("GET /api/transactions", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		rows, err := db.QueryContext(ctx, `
			SELECT id, trx_id, trace_id, nasabah_id, rekening_id, nomor_rekening, cabang_id, jenis_transaksi, jenis_akad, nominal, saldo_akhir, keterangan, waktu_trx
			FROM transaksi ORDER BY id DESC LIMIT 50
		`)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		defer rows.Close()
		items := []Transaksi{}
		for rows.Next() {
			var t Transaksi
			if err := rows.Scan(&t.ID, &t.TrxID, &t.TraceID, &t.NasabahID, &t.RekeningID, &t.NomorRekening, &t.CabangID, &t.JenisTransaksi, &t.JenisAkad, &t.Nominal, &t.SaldoAkhir, &t.Keterangan, &t.WaktuTrx); err == nil {
				items = append(items, t)
			}
		}
		writeJSON(w, http.StatusOK, items)
	})

	mux.HandleFunc("GET /api/transactions/audit", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		rows, err := db.QueryContext(ctx, `
			SELECT audit_id, trace_id, service_name, actor_who, when_at, from_where, action, entity_type, entity_id, data_before, data_after, outcome, reason
			FROM audit_trail ORDER BY audit_id DESC LIMIT 50
		`)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		defer rows.Close()
		items := []AuditRecord{}
		for rows.Next() {
			var a AuditRecord
			if err := rows.Scan(&a.AuditID, &a.TraceID, &a.Service, &a.ActorWho, &a.WhenAt, &a.FromWhere, &a.Action, &a.EntityType, &a.EntityID, &a.DataBefore, &a.DataAfter, &a.Outcome, &a.Reason); err == nil {
				items = append(items, a)
			}
		}
		writeJSON(w, http.StatusOK, items)
	})

	port := getEnv("PORT", "8082")
	logger.Info("service_started", "service", serviceName, "port", port, "node_ip", nodeIP)
	if err := http.ListenAndServe(":"+port, traceMiddleware(mux)); err != nil {
		os.Exit(1)
	}
}
