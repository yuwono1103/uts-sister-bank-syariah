package main

import (
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"strconv"
	"strings"
	"time"

	_ "github.com/lib/pq"
)

type Nasabah struct {
	ID          int       `json:"id"`
	NIK         string    `json:"nik"`
	NamaLengkap string    `json:"nama_lengkap"`
	Email       string    `json:"email"`
	CabangID    string    `json:"cabang_id"`
	CreatedAt   time.Time `json:"created_at"`
}

type Rekening struct {
	ID            int       `json:"id"`
	NasabahID     int       `json:"nasabah_id"`
	NamaNasabah   string    `json:"nama_nasabah,omitempty"`
	NomorRekening string    `json:"nomor_rekening"`
	JenisAkad     string    `json:"jenis_akad"`
	CabangID      string    `json:"cabang_id"`
	Saldo         int64     `json:"saldo"`
	Status        string    `json:"status"`
	UpdatedAt     time.Time `json:"updated_at"`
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
	db          *sql.DB
	logger      *slog.Logger
	serviceName = "account-service"
	nodeIP      = getEnv("NODE_IP", "100.73.190.30")
)

func getEnv(k, fallback string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return fallback
}

func genID(prefix string) string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return prefix + "-" + hex.EncodeToString(b)
}

func writeJSON(w http.ResponseWriter, code int, data any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(data)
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

func validAkad(a string) bool {
	switch a {
	case "Wadiah", "Mudharabah", "Murabahah", "Ijarah", "Musyarakah":
		return true
	default:
		return false
	}
}

func main() {
	logger = slog.New(slog.NewJSONHandler(os.Stdout, nil))

	dsn := fmt.Sprintf("host=%s port=%s user=%s password=%s dbname=%s sslmode=disable",
		getEnv("DB_HOST", "account-db"),
		getEnv("DB_PORT", "5432"),
		getEnv("DB_USER", "bank_app_user"),
		getEnv("DB_PASSWORD", "bank_app_pass"),
		getEnv("DB_NAME", "account_db"),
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

	mux := http.NewServeMux()

	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := db.PingContext(ctx); err != nil {
			writeJSON(w, http.StatusServiceUnavailable, map[string]any{"status": "unhealthy", "service": serviceName, "node": nodeIP, "db": "disconnected"})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{"status": "ok", "service": serviceName, "node": nodeIP, "db": "connected"})
	})

	// 1. Registrasi Nasabah + Buka Rekening Utama
	mux.HandleFunc("POST /api/accounts/register", func(w http.ResponseWriter, r *http.Request) {
		traceID := w.Header().Get("X-Trace-ID")
		clientIP := r.Header.Get("X-Real-IP")
		if clientIP == "" {
			clientIP = r.RemoteAddr
		}
		var req struct {
			NIK         string `json:"nik"`
			NamaLengkap string `json:"nama_lengkap"`
			Email       string `json:"email"`
			Password    string `json:"password"`
			CabangID    string `json:"cabang_id"`
			JenisAkad   string `json:"jenis_akad"`
			SetoranAwal int64  `json:"setoran_awal"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "format JSON tidak valid"})
			return
		}
		if len(strings.TrimSpace(req.NamaLengkap)) < 3 || req.Email == "" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "nama_lengkap dan email wajib diisi"})
			return
		}
		if req.CabangID == "" {
			req.CabangID = "CBG-BGR"
		}
		if !validAkad(req.JenisAkad) {
			req.JenisAkad = "Wadiah"
		}
		if req.SetoranAwal < 0 {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "setoran_awal tidak boleh negatif"})
			return
		}
		if req.NIK == "" {
			req.NIK = fmt.Sprintf("3271%012d", time.Now().UnixNano()%1000000000000)
		}
		if req.Password == "" {
			req.Password = "syariah123"
		}

		ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
		defer cancel()

		var nasabahID int
		err := db.QueryRowContext(ctx, `
			INSERT INTO nasabah (nik, nama_lengkap, email, password_hash, cabang_id)
			VALUES ($1, $2, $3, $4, $5) RETURNING id
		`, req.NIK, req.NamaLengkap, req.Email, req.Password, req.CabangID).Scan(&nasabahID)
		if err != nil {
			recordAudit(r.Context(), traceID, req.Email, clientIP, "NASABAH_REGISTERED", "nasabah", req.Email, nil, req, "FAILED", err.Error())
			writeJSON(w, http.StatusConflict, map[string]string{"error": "NIK atau email sudah terdaftar: " + err.Error()})
			return
		}

		noRek := fmt.Sprintf("7001%06d", time.Now().UnixNano()%1000000)
		var rek Rekening
		err = db.QueryRowContext(ctx, `
			INSERT INTO rekening (nasabah_id, nomor_rekening, jenis_akad, cabang_id, saldo, status)
			VALUES ($1, $2, $3, $4, $5, 'AKTIF')
			RETURNING id, nasabah_id, nomor_rekening, jenis_akad, cabang_id, saldo, status, updated_at
		`, nasabahID, noRek, req.JenisAkad, req.CabangID, req.SetoranAwal).Scan(
			&rek.ID, &rek.NasabahID, &rek.NomorRekening, &rek.JenisAkad, &rek.CabangID, &rek.Saldo, &rek.Status, &rek.UpdatedAt,
		)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": "gagal membuat rekening awal"})
			return
		}
		rek.NamaNasabah = req.NamaLengkap

		recordAudit(r.Context(), traceID, req.Email, clientIP, "NASABAH_REGISTERED", "nasabah", strconv.Itoa(nasabahID), map[string]any{}, map[string]any{"nasabah_id": nasabahID, "nama": req.NamaLengkap, "rekening": noRek, "saldo": req.SetoranAwal}, "SUCCESS", "Registrasi nasabah dan pembukaan rekening baru")

		writeJSON(w, http.StatusCreated, map[string]any{
			"message":  "Registrasi nasabah dan rekening berhasil",
			"trace_id": traceID,
			"nasabah":  Nasabah{ID: nasabahID, NIK: req.NIK, NamaLengkap: req.NamaLengkap, Email: req.Email, CabangID: req.CabangID},
			"rekening": rek,
		})
	})

	// 2. Login Nasabah (Audit Trail tercatat baik SUCCESS maupun FAILED)
	mux.HandleFunc("POST /api/accounts/login", func(w http.ResponseWriter, r *http.Request) {
		traceID := w.Header().Get("X-Trace-ID")
		clientIP := r.Header.Get("X-Real-IP")
		if clientIP == "" {
			clientIP = r.RemoteAddr
		}
		var req struct {
			Email    string `json:"email"`
			Password string `json:"password"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "invalid json"})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()

		var n Nasabah
		var passDB string
		err := db.QueryRowContext(ctx, `SELECT id, nik, nama_lengkap, email, password_hash, cabang_id, created_at FROM nasabah WHERE email=$1`, req.Email).
			Scan(&n.ID, &n.NIK, &n.NamaLengkap, &n.Email, &passDB, &n.CabangID, &n.CreatedAt)
		if err != nil || passDB != req.Password {
			recordAudit(r.Context(), traceID, req.Email, clientIP, "LOGIN_ATTEMPT", "nasabah", req.Email, nil, map[string]string{"email": req.Email}, "FAILED", "Kredensial tidak cocok")
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": "email atau password salah"})
			return
		}

		recordAudit(r.Context(), traceID, n.Email, clientIP, "LOGIN_SUCCESS", "nasabah", strconv.Itoa(n.ID), nil, map[string]any{"nasabah_id": n.ID, "email": n.Email}, "SUCCESS", "Login nasabah berhasil")
		writeJSON(w, http.StatusOK, map[string]any{"message": "Login berhasil", "trace_id": traceID, "nasabah": n})
	})

	// 3. List Rekening
	mux.HandleFunc("GET /api/accounts/rekening", func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()

		rows, err := db.QueryContext(ctx, `
			SELECT r.id, r.nasabah_id, n.nama_lengkap, r.nomor_rekening, r.jenis_akad, r.cabang_id, r.saldo, r.status, r.updated_at
			FROM rekening r JOIN nasabah n ON r.nasabah_id = n.id
			ORDER BY r.id ASC
		`)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		defer rows.Close()

		list := []Rekening{}
		for rows.Next() {
			var item Rekening
			if err := rows.Scan(&item.ID, &item.NasabahID, &item.NamaNasabah, &item.NomorRekening, &item.JenisAkad, &item.CabangID, &item.Saldo, &item.Status, &item.UpdatedAt); err == nil {
				list = append(list, item)
			}
		}
		writeJSON(w, http.StatusOK, list)
	})

	// 4. Detail Rekening by ID (Idempotent endpoint untuk dipanggil antar-service)
	mux.HandleFunc("GET /api/accounts/rekening/{id}", func(w http.ResponseWriter, r *http.Request) {
		id, err := strconv.Atoi(r.PathValue("id"))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "id tidak valid"})
			return
		}
		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()

		var item Rekening
		err = db.QueryRowContext(ctx, `
			SELECT r.id, r.nasabah_id, n.nama_lengkap, r.nomor_rekening, r.jenis_akad, r.cabang_id, r.saldo, r.status, r.updated_at
			FROM rekening r JOIN nasabah n ON r.nasabah_id = n.id WHERE r.id=$1
		`, id).Scan(&item.ID, &item.NasabahID, &item.NamaNasabah, &item.NomorRekening, &item.JenisAkad, &item.CabangID, &item.Saldo, &item.Status, &item.UpdatedAt)
		if errors.Is(err, sql.ErrNoRows) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "rekening tidak ditemukan"})
			return
		}
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		writeJSON(w, http.StatusOK, item)
	})

	// 5. Buka Rekening Tambahan untuk Nasabah Existing
	mux.HandleFunc("POST /api/accounts/rekening", func(w http.ResponseWriter, r *http.Request) {
		traceID := w.Header().Get("X-Trace-ID")
		var req struct {
			NasabahID int    `json:"nasabah_id"`
			JenisAkad string `json:"jenis_akad"`
			CabangID  string `json:"cabang_id"`
			Saldo     int64  `json:"saldo"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "json tidak valid"})
			return
		}
		if !validAkad(req.JenisAkad) {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "jenis_akad harus Wadiah/Mudharabah/Murabahah/Ijarah/Musyarakah"})
			return
		}
		if req.CabangID == "" {
			req.CabangID = "CBG-BGR"
		}
		noRek := fmt.Sprintf("7002%06d", time.Now().UnixNano()%1000000)

		ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
		defer cancel()

		var rek Rekening
		err := db.QueryRowContext(ctx, `
			INSERT INTO rekening (nasabah_id, nomor_rekening, jenis_akad, cabang_id, saldo, status)
			VALUES ($1, $2, $3, $4, $5, 'AKTIF')
			RETURNING id, nasabah_id, nomor_rekening, jenis_akad, cabang_id, saldo, status, updated_at
		`, req.NasabahID, noRek, req.JenisAkad, req.CabangID, req.Saldo).Scan(
			&rek.ID, &rek.NasabahID, &rek.NomorRekening, &rek.JenisAkad, &rek.CabangID, &rek.Saldo, &rek.Status, &rek.UpdatedAt,
		)
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "gagal membuka rekening: " + err.Error()})
			return
		}
		recordAudit(r.Context(), traceID, fmt.Sprintf("nasabah#%d", req.NasabahID), r.RemoteAddr, "REKENING_OPENED", "rekening", rek.NomorRekening, map[string]any{}, rek, "SUCCESS", "Pembukaan rekening syariah baru")
		writeJSON(w, http.StatusCreated, rek)
	})

	// 6. Internal Idempotent Balance Adjustment (Dipanggil oleh transaction-service & financing-service)
	mux.HandleFunc("POST /internal/rekening/{id}/adjust", func(w http.ResponseWriter, r *http.Request) {
		traceID := w.Header().Get("X-Trace-ID")
		idemKey := r.Header.Get("Idempotency-Key")
		id, err := strconv.Atoi(r.PathValue("id"))
		if err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "id rekening tidak valid"})
			return
		}

		ctx, cancel := context.WithTimeout(r.Context(), 4*time.Second)
		defer cancel()

		// Cek idempotency key jika ada agar retry aman dari double-debit/credit
		if idemKey != "" {
			var cached string
			if err := db.QueryRowContext(ctx, `SELECT response_body FROM idempotency_keys WHERE idem_key=$1`, idemKey).Scan(&cached); err == nil {
				logger.Info("idempotent_hit", "trace_id", traceID, "idem_key", idemKey)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(cached))
				return
			}
		}

		var req struct {
			Delta         int64  `json:"delta"` // positif = kredit/setor, negatif = debit/tarik
			SourceService string `json:"source_service"`
			Reason        string `json:"reason"`
		}
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "json tidak valid"})
			return
		}

		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		defer tx.Rollback()

		var rek Rekening
		err = tx.QueryRowContext(ctx, `
			SELECT id, nasabah_id, nomor_rekening, jenis_akad, cabang_id, saldo, status
			FROM rekening WHERE id=$1 FOR UPDATE
		`, id).Scan(&rek.ID, &rek.NasabahID, &rek.NomorRekening, &rek.JenisAkad, &rek.CabangID, &rek.Saldo, &rek.Status)
		if errors.Is(err, sql.ErrNoRows) {
			writeJSON(w, http.StatusNotFound, map[string]string{"error": "rekening tidak ditemukan"})
			return
		}
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		if rek.Status != "AKTIF" {
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "rekening berstatus NONAKTIF"})
			return
		}

		saldoSebelum := rek.Saldo
		saldoSesudah := saldoSebelum + req.Delta
		if saldoSesudah < 0 {
			recordAudit(r.Context(), traceID, req.SourceService, r.RemoteAddr, "SALDO_ADJUST", "rekening", rek.NomorRekening,
				map[string]any{"saldo": saldoSebelum}, map[string]any{"delta": req.Delta}, "FAILED", "Saldo tidak mencukupi")
			writeJSON(w, http.StatusBadRequest, map[string]string{"error": "saldo tidak mencukupi"})
			return
		}

		err = tx.QueryRowContext(ctx, `
			UPDATE rekening SET saldo=$1, updated_at=NOW() WHERE id=$2 RETURNING updated_at
		`, saldoSesudah, id).Scan(&rek.UpdatedAt)
		if err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}
		rek.Saldo = saldoSesudah

		respBytes, _ := json.Marshal(rek)
		if idemKey != "" {
			_, _ = tx.ExecContext(ctx, `INSERT INTO idempotency_keys (idem_key, response_body) VALUES ($1, $2) ON CONFLICT DO NOTHING`, idemKey, string(respBytes))
		}

		if err := tx.Commit(); err != nil {
			writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
			return
		}

		recordAudit(r.Context(), traceID, req.SourceService, r.RemoteAddr, "SALDO_ADJUST", "rekening", rek.NomorRekening,
			map[string]any{"saldo": saldoSebelum}, map[string]any{"saldo": saldoSesudah, "delta": req.Delta}, "SUCCESS", req.Reason)

		writeJSON(w, http.StatusOK, rek)
	})

	// 7. Read-Only Audit Trail
	mux.HandleFunc("GET /api/accounts/audit", func(w http.ResponseWriter, r *http.Request) {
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

	port := getEnv("PORT", "8081")
	logger.Info("service_started", "service", serviceName, "port", port, "node_ip", nodeIP)
	if err := http.ListenAndServe(":"+port, traceMiddleware(mux)); err != nil {
		logger.Error("server_fatal", "error", err.Error())
		os.Exit(1)
	}
}
