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

type Pembiayaan struct {
	ID               int       `json:"id"`
	KodePembiayaan   string    `json:"kode_pembiayaan"`
	NasabahID        int       `json:"nasabah_id"`
	RekeningID       int       `json:"rekening_id"`
	NomorRekening    string    `json:"nomor_rekening"`
	CabangID         string    `json:"cabang_id"`
	JenisAkad        string    `json:"jenis_akad"`
	TujuanPembiayaan string    `json:"tujuan_pembiayaan"`
	PokokPembiayaan  int64     `json:"pokok_pembiayaan"`
	MarginSyariah    int64     `json:"margin_syariah"`
	TotalKewajiban   int64     `json:"total_kewajiban"`
	SisaKewajiban    int64     `json:"sisa_kewajiban"`
	TenorBulan       int       `json:"tenor_bulan"`
	AngsuranPerBulan int64     `json:"angsuran_per_bulan"`
	AngsuranTerbayar int       `json:"angsuran_terbayar"`
	Status           string    `json:"status"`
	CreatedAt        time.Time `json:"created_at"`
}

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
	serviceName    = "financing-service"
	nodeIP         = getEnv("NODE_IP", "100.83.153.96")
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
			data, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			cancel()
			if resp.StatusCode < 500 {
				return resp.StatusCode, data, nil
			}
			lastErr = fmt.Errorf("status %d", resp.StatusCode)
		} else {
			cancel()
			lastErr = err
		}
		logger.Warn("idempotent_call_retry", "service", serviceName, "trace_id", traceID, "attempt", attempt, "error", lastErr.Error())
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
	_, _ = db.ExecContext(qCtx, `
		INSERT INTO audit_trail (trace_id, service_name, actor_who, from_where, action, entity_type, entity_id, data_before, data_after, outcome, reason)
		VALUES ($1, $2, $3, $4, $5, $6, $7, $8::jsonb, $9::jsonb, $10, $11)
	`, traceID, serviceName, actor, fromWhere, action, entityType, entityID, string(bBefore), string(bAfter), outcome, reason)
}

func publishEvent(ev BankTransaksiEvent) {
	if js == nil {
		return
	}
	payload, _ := json.Marshal(ev)
	msg := &nats.Msg{Subject: "bank.transaksi.dibuat", Data: payload, Header: nats.Header{}}
	msg.Header.Set("X-Trace-ID", ev.TraceID)
	msg.Header.Set("Nats-Msg-Id", ev.TrxID)
	if ack, err := js.PublishMsg(msg); err == nil {
		logger.Info("nats_event_published", "service", serviceName, "trace_id", ev.TraceID, "trx_id", ev.TrxID, "seq", ack.Sequence)
	}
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
		logger.Info("http_request", "service", serviceName, "node_ip", nodeIP, "trace_id", traceID, "request_id", reqID, "method", r.Method, "path", r.URL.Path, "duration_ms", time.Since(start).Milliseconds())
	})
}

func initNATS() {
	for i := 1; i <= 10; i++ {
		var err error
		nc, err = nats.Connect(natsURL, nats.Timeout(3*time.Second))
		if err == nil {
			js, err = nc.JetStream()
			if err == nil {
				_, _ = js.AddStream(&nats.StreamConfig{Name: "BANK", Subjects: []string{"bank.>"}, Storage: nats.FileStorage})
				return
			}
		}
		time.Sleep(2 * time.Second)
	}
}

func main() {
	logger = slog.New(slog.NewJSONHandler(os.Stdout, nil))
	dsn := fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=disable",
		getEnv("DB_HOST", "financing-db"), getEnv("DB_PORT", "5432"), getEnv("DB_USER", "bank_app_user"), getEnv("DB_PASSWORD", "bank_app_pass"), getEnv("DB_NAME", "financing_db"))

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
	go initNATS()

	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if db.PingContext(ctx) != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "unhealthy", "service": serviceName, "node": nodeIP})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "service": serviceName, "node": nodeIP, "db": "connected"})
	})

	// 1. Pengajuan & Pencairan Pembiayaan Syariah (Murabahah / Ijarah)
	mux.HandleFunc("POST /api/financing/ajukan", func(w http.ResponseWriter, r *http.Request) {
		traceID := w.Header().Get("X-Trace-ID")
		reqID := w.Header().Get("X-Request-ID")
		var req struct {
			RekeningID       int    `json:"rekening_id"`
			JenisAkad        string `json:"jenis_akad"`
			TujuanPembiayaan string `json:"tujuan_pembiayaan"`
			PokokPembiayaan  int64  `json:"pokok_pembiayaan"`
			TenorBulan       int    `json:"tenor_bulan"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.PokokPembiayaan <= 0 || req.TenorBulan <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "pokok_pembiayaan dan tenor_bulan harus > 0"})
			return
		}
		if req.JenisAkad != "Murabahah" && req.JenisAkad != "Ijarah" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "jenis_akad pembiayaan harus Murabahah atau Ijarah"})
			return
		}
		if req.TujuanPembiayaan == "" {
			req.TujuanPembiayaan = "Pembiayaan Modal Usaha Halal"
		}

		// Cek rekening di Node A
		stGet, rawRek, err := doIdempotentRequest(r.Context(), "GET", fmt.Sprintf("%s/api/accounts/rekening/%d", accountBaseURL, req.RekeningID), traceID, reqID, "", nil)
		if err != nil || stGet != http.StatusOK {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": "rekening tidak ditemukan atau account-service tidak aktif"})
			return
		}
		var rek RekeningDTO
		_ = json.Unmarshal(rawRek, &rek)

		// Perhitungan Margin Syariah (flat 8% per tahun disepakati di awal akad)
		margin := (req.PokokPembiayaan * 8 * int64(req.TenorBulan)) / (100 * 12)
		total := req.PokokPembiayaan + margin
		angsuran := total / int64(req.TenorBulan)
		kode := genID("FIN")

		// Cairkan dana pokok ke rekening nasabah di Node A
		disburseBody, _ := json.Marshal(map[string]any{
			"delta":          req.PokokPembiayaan,
			"source_service": serviceName,
			"reason":         "Pencairan pembiayaan " + req.JenisAkad + " " + kode,
		})
		stAdj, rawAfter, err := doIdempotentRequest(r.Context(), "POST", fmt.Sprintf("%s/internal/rekening/%d/adjust", accountBaseURL, req.RekeningID), traceID, reqID, "idem-"+kode, disburseBody)
		if err != nil || stAdj != http.StatusOK {
			writeJSON(w, http.StatusBadGateway, map[string]string{"error": "gagal mencairkan dana pembiayaan ke rekening"})
			return
		}
		var rekAfter RekeningDTO
		_ = json.Unmarshal(rawAfter, &rekAfter)

		qCtx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		var p Pembiayaan
		err = db.QueryRowContext(qCtx, `
			INSERT INTO pembiayaan (kode_pembiayaan, nasabah_id, rekening_id, nomor_rekening, cabang_id, jenis_akad, tujuan_pembiayaan, pokok_pembiayaan, margin_syariah, total_kewajiban, sisa_kewajiban, tenor_bulan, angsuran_per_bulan, status)
			VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$10,$11,$12,'BERJALAN')
			RETURNING id, kode_pembiayaan, nasabah_id, rekening_id, nomor_rekening, cabang_id, jenis_akad, tujuan_pembiayaan, pokok_pembiayaan, margin_syariah, total_kewajiban, sisa_kewajiban, tenor_bulan, angsuran_per_bulan, angsuran_terbayar, status, created_at
		`, kode, rek.NasabahID, rek.ID, rek.NomorRekening, rek.CabangID, req.JenisAkad, req.TujuanPembiayaan, req.PokokPembiayaan, margin, total, req.TenorBulan, angsuran).Scan(
			&p.ID, &p.KodePembiayaan, &p.NasabahID, &p.RekeningID, &p.NomorRekening, &p.CabangID, &p.JenisAkad, &p.TujuanPembiayaan, &p.PokokPembiayaan, &p.MarginSyariah, &p.TotalKewajiban, &p.SisaKewajiban, &p.TenorBulan, &p.AngsuranPerBulan, &p.AngsuranTerbayar, &p.Status, &p.CreatedAt,
		)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}

		recordAudit(r.Context(), traceID, rek.NamaNasabah, r.RemoteAddr, "PEMBIAYAAN_DISBURSED", "pembiayaan", p.KodePembiayaan,
			map[string]any{"saldo_rekening": rek.Saldo},
			map[string]any{"kode": p.KodePembiayaan, "akad": p.JenisAkad, "pokok": p.PokokPembiayaan, "total_kewajiban": p.TotalKewajiban, "saldo_baru": rekAfter.Saldo},
			"SUCCESS", req.TujuanPembiayaan)

		now := time.Now().UTC()
		publishEvent(BankTransaksiEvent{
			TrxID: genID("TRX-FIN"), NasabahID: rekAfter.NasabahID, RekeningID: rekAfter.ID, NomorRekening: rekAfter.NomorRekening,
			CabangID: rekAfter.CabangID, JenisTransaksi: "PENCAIRAN_PEMBIAYAAN", JenisAkad: p.JenisAkad,
			Nominal: req.PokokPembiayaan, SaldoAkhir: rekAfter.Saldo, Keterangan: "Pencairan " + p.KodePembiayaan + " (" + req.TujuanPembiayaan + ")",
			WaktuTrx: now.Format(time.RFC3339), OccurredAt: now.Format(time.RFC3339), TraceID: traceID, RequestID: reqID, SourceService: serviceName,
		})

		writeJSON(w, http.StatusCreated, map[string]any{"message": "Pembiayaan syariah disetujui dan dicairkan", "trace_id": traceID, "pembiayaan": p})
	})

	// 2. Bayar Angsuran Pembiayaan
	mux.HandleFunc("POST /api/financing/{id}/angsuran", func(w http.ResponseWriter, r *http.Request) {
		traceID := w.Header().Get("X-Trace-ID")
		reqID := w.Header().Get("X-Request-ID")
		id, err := strconv.Atoi(r.PathValue("id"))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "id pembiayaan tidak valid"})
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
		defer cancel()

		var p Pembiayaan
		err = db.QueryRowContext(ctx, `
			SELECT id, kode_pembiayaan, nasabah_id, rekening_id, nomor_rekening, cabang_id, jenis_akad, tujuan_pembiayaan, pokok_pembiayaan, margin_syariah, total_kewajiban, sisa_kewajiban, tenor_bulan, angsuran_per_bulan, angsuran_terbayar, status
			FROM pembiayaan WHERE id=$1
		`, id).Scan(&p.ID, &p.KodePembiayaan, &p.NasabahID, &p.RekeningID, &p.NomorRekening, &p.CabangID, &p.JenisAkad, &p.TujuanPembiayaan, &p.PokokPembiayaan, &p.MarginSyariah, &p.TotalKewajiban, &p.SisaKewajiban, &p.TenorBulan, &p.AngsuranPerBulan, &p.AngsuranTerbayar, &p.Status)
		if err != nil {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "pembiayaan tidak ditemukan"})
			return
		}
		if p.Status == "LUNAS" || p.SisaKewajiban <= 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "pembiayaan sudah lunas"})
			return
		}

		nominalBayar := p.AngsuranPerBulan
		if nominalBayar > p.SisaKewajiban || p.AngsuranTerbayar+1 == p.TenorBulan {
			nominalBayar = p.SisaKewajiban
		}

		idemKey := fmt.Sprintf("angsuran-%s-ke-%d", p.KodePembiayaan, p.AngsuranTerbayar+1)
		debitBody, _ := json.Marshal(map[string]any{
			"delta":          -nominalBayar,
			"source_service": serviceName,
			"reason":         fmt.Sprintf("Angsuran ke-%d %s", p.AngsuranTerbayar+1, p.KodePembiayaan),
		})
		stAdj, rawAfter, err := doIdempotentRequest(r.Context(), "POST", fmt.Sprintf("%s/internal/rekening/%d/adjust", accountBaseURL, p.RekeningID), traceID, reqID, idemKey, debitBody)
		if err != nil || stAdj != http.StatusOK {
			recordAudit(r.Context(), traceID, p.NomorRekening, r.RemoteAddr, "PEMBIAYAAN_ANGSURAN", "pembiayaan", p.KodePembiayaan,
				map[string]any{"sisa_kewajiban": p.SisaKewajiban}, map[string]any{"nominal_bayar": nominalBayar}, "FAILED", "Saldo rekening tidak mencukupi")
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "gagal mendebit angsuran (saldo rekening tidak mencukupi)"})
			return
		}
		var rekAfter RekeningDTO
		_ = json.Unmarshal(rawAfter, &rekAfter)

		sisaSebelum := p.SisaKewajiban
		p.SisaKewajiban -= nominalBayar
		p.AngsuranTerbayar++
		if p.SisaKewajiban <= 0 {
			p.SisaKewajiban = 0
			p.Status = "LUNAS"
		}

		_, _ = db.ExecContext(ctx, `
			UPDATE pembiayaan SET sisa_kewajiban=$1, angsuran_terbayar=$2, status=$3 WHERE id=$4
		`, p.SisaKewajiban, p.AngsuranTerbayar, p.Status, p.ID)

		recordAudit(r.Context(), traceID, rekAfter.NamaNasabah, r.RemoteAddr, "PEMBIAYAAN_ANGSURAN", "pembiayaan", p.KodePembiayaan,
			map[string]any{"sisa_kewajiban": sisaSebelum}, map[string]any{"sisa_kewajiban": p.SisaKewajiban, "angsuran_ke": p.AngsuranTerbayar, "status": p.Status},
			"SUCCESS", fmt.Sprintf("Pembayaran angsuran ke-%d", p.AngsuranTerbayar))

		now := time.Now().UTC()
		publishEvent(BankTransaksiEvent{
			TrxID: genID("TRX-ANG"), NasabahID: rekAfter.NasabahID, RekeningID: rekAfter.ID, NomorRekening: rekAfter.NomorRekening,
			CabangID: rekAfter.CabangID, JenisTransaksi: "BAYAR_ANGSURAN", JenisAkad: p.JenisAkad,
			Nominal: nominalBayar, SaldoAkhir: rekAfter.Saldo, Keterangan: fmt.Sprintf("Angsuran ke-%d/%d %s", p.AngsuranTerbayar, p.TenorBulan, p.KodePembiayaan),
			WaktuTrx: now.Format(time.RFC3339), OccurredAt: now.Format(time.RFC3339), TraceID: traceID, RequestID: reqID, SourceService: serviceName,
		})

		writeJSON(w, http.StatusOK, map[string]any{"message": "Pembayaran angsuran berhasil", "trace_id": traceID, "pembiayaan": p})
	})

	mux.HandleFunc("GET /api/financing", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()
		rows, err := db.QueryContext(ctx, `
			SELECT id, kode_pembiayaan, nasabah_id, rekening_id, nomor_rekening, cabang_id, jenis_akad, tujuan_pembiayaan, pokok_pembiayaan, margin_syariah, total_kewajiban, sisa_kewajiban, tenor_bulan, angsuran_per_bulan, angsuran_terbayar, status, created_at
			FROM pembiayaan ORDER BY id DESC
		`)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		defer rows.Close()
		items := []Pembiayaan{}
		for rows.Next() {
			var p Pembiayaan
			if err := rows.Scan(&p.ID, &p.KodePembiayaan, &p.NasabahID, &p.RekeningID, &p.NomorRekening, &p.CabangID, &p.JenisAkad, &p.TujuanPembiayaan, &p.PokokPembiayaan, &p.MarginSyariah, &p.TotalKewajiban, &p.SisaKewajiban, &p.TenorBulan, &p.AngsuranPerBulan, &p.AngsuranTerbayar, &p.Status, &p.CreatedAt); err == nil {
				items = append(items, p)
			}
		}
		writeJSON(w, http.StatusOK, items)
	})

	mux.HandleFunc("GET /api/financing/audit", func(w http.ResponseWriter, r *http.Request) {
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

	port := getEnv("PORT", "8083")
	logger.Info("service_started", "service", serviceName, "port", port, "node_ip", nodeIP)
	if err := http.ListenAndServe(":"+port, traceMiddleware(mux)); err != nil {
		os.Exit(1)
	}
}
