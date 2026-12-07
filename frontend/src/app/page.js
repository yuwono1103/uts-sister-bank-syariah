'use client';

import { useEffect, useState } from 'react';

const API = process.env.NEXT_PUBLIC_API_URL || 'http://100.73.190.30:8088';

function makeTraceId() {
  return 'trc-' + Math.random().toString(36).substring(2, 10) + Date.now().toString(36).slice(-4);
}

function makeIdemKey() {
  return 'idem-' + Math.random().toString(36).substring(2, 12);
}

export default function HomePage() {
  const [tab, setTab] = useState('rekening');
  const [lastTrace, setLastTrace] = useState('-');
  const [notice, setNotice] = useState(null);
  const [health, setHealth] = useState({});

  const [rekeningList, setRekeningList] = useState([]);
  const [trxList, setTrxList] = useState([]);
  const [finList, setFinList] = useState([]);
  const [mutasiList, setMutasiList] = useState([]);
  const [notifList, setNotifList] = useState([]);
  const [auditList, setAuditList] = useState([]);
  const [traceFilter, setTraceFilter] = useState('');

  // Form states
  const [regForm, setRegForm] = useState({ nama_lengkap: '', email: '', password: '', cabang_id: 'CBG-BGR', jenis_akad: 'Wadiah', setoran_awal: 1000000 });
  const [loginForm, setLoginForm] = useState({ email: 'ahmad@banksyariah.id', password: 'syariah123' });
  const [trxForm, setTrxForm] = useState({ jenis: 'setor', rekening_id: 1, rekening_tujuan_id: 2, nominal: 500000, keterangan: '' });
  const [finForm, setFinForm] = useState({ rekening_id: 1, jenis_akad: 'Murabahah', tujuan_pembiayaan: 'Pembelian Laptop & Server Lab', pokok_pembiayaan: 6000000, tenor_bulan: 6 });

  async function apiFetch(path, options = {}, traceId = makeTraceId()) {
    setLastTrace(traceId);
    const headers = {
      'Content-Type': 'application/json',
      'X-Trace-ID': traceId,
      ...(options.headers || {}),
    };
    const res = await fetch(`${API}${path}`, { ...options, headers });
    const data = await res.json().catch(() => ({}));
    return { ok: res.ok, status: res.status, data, traceId };
  }

  async function checkAllHealth() {
    const endpoints = [
      ['gateway (Node A)', '/healthz'],
      ['account-svc (Node A)', '/api/accounts/rekening'],
      ['transaction-svc (Node B)', '/api/transactions'],
      ['financing-svc (Node C)', '/api/financing'],
      ['notification-svc (Node B)', '/api/statements/mutasi'],
    ];
    const next = {};
    await Promise.all(endpoints.map(async ([label, path]) => {
      try {
        const ctrl = new AbortController();
        const t = setTimeout(() => ctrl.abort(), 2500);
        const r = await fetch(`${API}${path}`, { signal: ctrl.signal });
        clearTimeout(t);
        next[label] = r.ok;
      } catch {
        next[label] = false;
      }
    }));
    setHealth(next);
  }

  async function refreshAll() {
    checkAllHealth();
    try {
      const r1 = await fetch(`${API}/api/accounts/rekening`);
      if (r1.ok) setRekeningList(await r1.json());
    } catch {}
    try {
      const r2 = await fetch(`${API}/api/transactions`);
      if (r2.ok) setTrxList(await r2.json());
    } catch {}
    try {
      const r3 = await fetch(`${API}/api/financing`);
      if (r3.ok) setFinList(await r3.json());
    } catch {}
    try {
      const r4 = await fetch(`${API}/api/statements/mutasi`);
      if (r4.ok) setMutasiList(await r4.json());
      const r5 = await fetch(`${API}/api/statements/notifikasi`);
      if (r5.ok) setNotifList(await r5.json());
    } catch {}
    try {
      const [a1, a2, a3] = await Promise.all([
        fetch(`${API}/api/accounts/audit`).then(r => r.ok ? r.json() : []).catch(() => []),
        fetch(`${API}/api/transactions/audit`).then(r => r.ok ? r.json() : []).catch(() => []),
        fetch(`${API}/api/financing/audit`).then(r => r.ok ? r.json() : []).catch(() => []),
      ]);
      const merged = [...a1, ...a2, ...a3].sort((x, y) => new Date(y.when_at) - new Date(x.when_at));
      setAuditList(merged);
    } catch {}
  }

  useEffect(() => {
    refreshAll();
  }, []);

  async function handleRegister(e) {
    e.preventDefault();
    const trc = makeTraceId();
    const res = await apiFetch('/api/accounts/register', {
      method: 'POST',
      body: JSON.stringify({ ...regForm, setoran_awal: Number(regForm.setoran_awal) }),
    }, trc);
    if (res.ok) {
      setNotice({ type: 'ok', text: `Nasabah & Rekening ${res.data.rekening?.nomor_rekening} berhasil dibuat! (Trace ID: ${trc})` });
      setRegForm({ ...regForm, nama_lengkap: '', email: '' });
      refreshAll();
    } else {
      setNotice({ type: 'err', text: res.data.error || 'Gagal registrasi' });
    }
  }

  async function handleLogin(e) {
    e.preventDefault();
    const trc = makeTraceId();
    const res = await apiFetch('/api/accounts/login', {
      method: 'POST',
      body: JSON.stringify(loginForm),
    }, trc);
    if (res.ok) {
      setNotice({ type: 'ok', text: `Login sukses sebagai ${res.data.nasabah?.nama_lengkap} — tercatat di Audit Trail! (Trace ID: ${trc})` });
      refreshAll();
    } else {
      setNotice({ type: 'err', text: `${res.data.error} — percobaan gagal tercatat di Audit Trail! (Trace ID: ${trc})` });
      refreshAll();
    }
  }

  async function handleTransaksi(e) {
    e.preventDefault();
    const trc = makeTraceId();
    const idem = makeIdemKey();
    let path = '/api/transactions/setor';
    let payload = { rekening_id: Number(trxForm.rekening_id), nominal: Number(trxForm.nominal), keterangan: trxForm.keterangan };
    if (trxForm.jenis === 'tarik') {
      path = '/api/transactions/tarik';
    } else if (trxForm.jenis === 'transfer') {
      path = '/api/transactions/transfer';
      payload = {
        rekening_asal_id: Number(trxForm.rekening_id),
        rekening_tujuan_id: Number(trxForm.rekening_tujuan_id),
        nominal: Number(trxForm.nominal),
        keterangan: trxForm.keterangan,
      };
    }
    const res = await apiFetch(path, {
      method: 'POST',
      headers: { 'Idempotency-Key': idem },
      body: JSON.stringify(payload),
    }, trc);
    if (res.ok) {
      setNotice({ type: 'ok', text: `${res.data.message} | Event dikirim ke NATS JetStream | Trace ID: ${trc}` });
      setTimeout(refreshAll, 500);
    } else {
      setNotice({ type: 'err', text: res.data.error || 'Transaksi gagal' });
      refreshAll();
    }
  }

  async function handleAjukanFin(e) {
    e.preventDefault();
    const trc = makeTraceId();
    const res = await apiFetch('/api/financing/ajukan', {
      method: 'POST',
      body: JSON.stringify({
        ...finForm,
        rekening_id: Number(finForm.rekening_id),
        pokok_pembiayaan: Number(finForm.pokok_pembiayaan),
        tenor_bulan: Number(finForm.tenor_bulan),
      }),
    }, trc);
    if (res.ok) {
      setNotice({ type: 'ok', text: `${res.data.message} (${res.data.pembiayaan?.kode_pembiayaan}) | Trace ID: ${trc}` });
      setTimeout(refreshAll, 500);
    } else {
      setNotice({ type: 'err', text: res.data.error || 'Pengajuan gagal' });
    }
  }

  async function handleBayarAngsuran(finId) {
    const trc = makeTraceId();
    const res = await apiFetch(`/api/financing/${finId}/angsuran`, { method: 'POST' }, trc);
    if (res.ok) {
      setNotice({ type: 'ok', text: `${res.data.message} | Trace ID: ${trc}` });
      setTimeout(refreshAll, 500);
    } else {
      setNotice({ type: 'err', text: res.data.error || 'Gagal bayar angsuran' });
      refreshAll();
    }
  }

  const filteredAudit = traceFilter
    ? auditList.filter(a => a.trace_id.toLowerCase().includes(traceFilter.toLowerCase()))
    : auditList;

  return (
    <div className="wrap">
      <div className="hero">
        <div>
          <h1 style={{ fontSize: '20px' }}>Bank Syariah — Microservices Terdistribusi (3 Node Tailscale)</h1>
          <p style={{ fontSize: '13px', opacity: 0.9 }}>Next.js + API Gateway + 4 Go Microservices + 4 PostgreSQL + NATS JetStream</p>
        </div>
        <div className="badge-box">
          <div>Gateway : {API}</div>
          <div>Last Trace ID : <strong>{lastTrace}</strong></div>
        </div>
      </div>

      <div className="health-bar">
        {Object.entries(health).map(([name, isUp]) => (
          <span key={name} className={`pill ${isUp ? 'ok' : 'down'}`}>
            {isUp ? '● ONLINE' : '▲ DOWN'} — {name}
          </span>
        ))}
        <button className="btn btn-sm" onClick={refreshAll}>Refresh Semua Node</button>
      </div>

      {notice && (
        <div className={`alert ${notice.type}`}>
          {notice.text}
        </div>
      )}

      <div className="tabs">
        <button className={`tab ${tab === 'rekening' ? 'active' : ''}`} onClick={() => setTab('rekening')}>1. Nasabah & Rekening (Node A)</button>
        <button className={`tab ${tab === 'transaksi' ? 'active' : ''}`} onClick={() => setTab('transaksi')}>2. Setor / Tarik / Transfer (Node B)</button>
        <button className={`tab ${tab === 'pembiayaan' ? 'active' : ''}`} onClick={() => setTab('pembiayaan')}>3. Pembiayaan Syariah (Node C)</button>
        <button className={`tab ${tab === 'mutasi' ? 'active' : ''}`} onClick={() => setTab('mutasi')}>4. Mutasi & Notifikasi NATS (Node B)</button>
        <button className={`tab ${tab === 'audit' ? 'active' : ''}`} onClick={() => setTab('audit')}>5. Audit Trail Append-Only (All Nodes)</button>
      </div>

      {tab === 'rekening' && (
        <div className="grid2">
          <div>
            <div className="card">
              <h3>Registrasi Nasabah & Buka Rekening Baru</h3>
              <form onSubmit={handleRegister}>
                <label>Nama Lengkap</label>
                <input required value={regForm.nama_lengkap} onChange={e => setRegForm({ ...regForm, nama_lengkap: e.target.value })} placeholder="Contoh: Fatimah Azzahra" />
                <label>Email</label>
                <input required type="email" value={regForm.email} onChange={e => setRegForm({ ...regForm, email: e.target.value })} placeholder="fatimah@banksyariah.id" />
                <label>Jenis Akad Rekening</label>
                <select value={regForm.jenis_akad} onChange={e => setRegForm({ ...regForm, jenis_akad: e.target.value })}>
                  <option value="Wadiah">Wadiah (Titipan)</option>
                  <option value="Mudharabah">Mudharabah (Bagi Hasil)</option>
                  <option value="Musyarakah">Musyarakah</option>
                </select>
                <label>Kode Cabang</label>
                <input value={regForm.cabang_id} onChange={e => setRegForm({ ...regForm, cabang_id: e.target.value })} />
                <label>Setoran Awal (Rp tanpa titik)</label>
                <input type="number" value={regForm.setoran_awal} onChange={e => setRegForm({ ...regForm, setoran_awal: e.target.value })} />
                <button className="btn" type="submit">Daftar & Buka Rekening</button>
              </form>
            </div>

            <div className="card">
              <h3>Simulasi Login Nasabah (Uji Audit Trail)</h3>
              <form onSubmit={handleLogin}>
                <label>Email</label>
                <input value={loginForm.email} onChange={e => setLoginForm({ ...loginForm, email: e.target.value })} />
                <label>Password (default: syariah123)</label>
                <input type="password" value={loginForm.password} onChange={e => setLoginForm({ ...loginForm, password: e.target.value })} />
                <button className="btn" type="submit">Login Nasabah</button>
              </form>
            </div>
          </div>

          <div className="card">
            <h3>Daftar Rekening Aktif (account-service — Node A)</h3>
            <table>
              <thead>
                <tr><th>ID</th><th>No. Rekening</th><th>Nasabah</th><th>Akad</th><th>Cabang</th><th>Saldo</th></tr>
              </thead>
              <tbody>
                {rekeningList.map(r => (
                  <tr key={r.id}>
                    <td>{r.id}</td>
                    <td><strong>{r.nomor_rekening}</strong></td>
                    <td>{r.nama_nasabah}</td>
                    <td>{r.jenis_akad}</td>
                    <td>{r.cabang_id}</td>
                    <td><strong>Rp {Number(r.saldo).toLocaleString('id-ID')}</strong></td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {tab === 'transaksi' && (
        <div className="grid2">
          <div className="card">
            <h3>Eksekusi Transaksi Keuangan</h3>
            <form onSubmit={handleTransaksi}>
              <label>Jenis Transaksi</label>
              <select value={trxForm.jenis} onChange={e => setTrxForm({ ...trxForm, jenis: e.target.value })}>
                <option value="setor">Setor Tunai (Kredit)</option>
                <option value="tarik">Tarik Tunai (Debit)</option>
                <option value="transfer">Transfer Antar Rekening</option>
              </select>
              <label>{trxForm.jenis === 'transfer' ? 'Rekening Pengirim' : 'Rekening Target'}</label>
              <select value={trxForm.rekening_id} onChange={e => setTrxForm({ ...trxForm, rekening_id: e.target.value })}>
                {rekeningList.map(r => (
                  <option key={r.id} value={r.id}>{r.nomor_rekening} — {r.nama_nasabah} (Rp {Number(r.saldo).toLocaleString('id-ID')})</option>
                ))}
              </select>
              {trxForm.jenis === 'transfer' && (
                <>
                  <label>Rekening Penerima</label>
                  <select value={trxForm.rekening_tujuan_id} onChange={e => setTrxForm({ ...trxForm, rekening_tujuan_id: e.target.value })}>
                    {rekeningList.map(r => (
                      <option key={r.id} value={r.id}>{r.nomor_rekening} — {r.nama_nasabah}</option>
                    ))}
                  </select>
                </>
              )}
              <label>Nominal (Rp tanpa titik)</label>
              <input type="number" required value={trxForm.nominal} onChange={e => setTrxForm({ ...trxForm, nominal: e.target.value })} />
              <label>Keterangan</label>
              <input value={trxForm.keterangan} onChange={e => setTrxForm({ ...trxForm, keterangan: e.target.value })} placeholder="Opsional" />
              <button className="btn" type="submit">Proses Transaksi</button>
            </form>
          </div>

          <div className="card">
            <h3>Riwayat Transaksi (transaction-service — Node B)</h3>
            <table>
              <thead>
                <tr><th>Trx ID</th><th>Rekening</th><th>Jenis</th><th>Nominal</th><th>Saldo Akhir</th><th>Trace ID</th></tr>
              </thead>
              <tbody>
                {trxList.map(t => (
                  <tr key={t.id}>
                    <td><code>{t.trx_id}</code></td>
                    <td>{t.nomor_rekening}</td>
                    <td>{t.jenis_transaksi}</td>
                    <td>Rp {Number(t.nominal).toLocaleString('id-ID')}</td>
                    <td>Rp {Number(t.saldo_akhir).toLocaleString('id-ID')}</td>
                    <td><code>{t.trace_id}</code></td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {tab === 'pembiayaan' && (
        <div className="grid2">
          <div className="card">
            <h3>Pengajuan Pembiayaan Syariah</h3>
            <form onSubmit={handleAjukanFin}>
              <label>Rekening Pencairan & Autodebet</label>
              <select value={finForm.rekening_id} onChange={e => setFinForm({ ...finForm, rekening_id: e.target.value })}>
                {rekeningList.map(r => (
                  <option key={r.id} value={r.id}>{r.nomor_rekening} — {r.nama_nasabah}</option>
                ))}
              </select>
              <label>Akad Pembiayaan</label>
              <select value={finForm.jenis_akad} onChange={e => setFinForm({ ...finForm, jenis_akad: e.target.value })}>
                <option value="Murabahah">Murabahah (Jual Beli Margin Tetap)</option>
                <option value="Ijarah">Ijarah (Sewa Manfaat / Jasa)</option>
              </select>
              <label>Tujuan Pembiayaan</label>
              <input required value={finForm.tujuan_pembiayaan} onChange={e => setFinForm({ ...finForm, tujuan_pembiayaan: e.target.value })} />
              <label>Pokok Pembiayaan (Rp)</label>
              <input type="number" required value={finForm.pokok_pembiayaan} onChange={e => setFinForm({ ...finForm, pokok_pembiayaan: e.target.value })} />
              <label>Tenor (Bulan)</label>
              <input type="number" required value={finForm.tenor_bulan} onChange={e => setFinForm({ ...finForm, tenor_bulan: e.target.value })} />
              <button className="btn" type="submit">Ajukan & Cairkan Dana</button>
            </form>
          </div>

          <div className="card">
            <h3>Daftar Pembiayaan Aktif (financing-service — Node C)</h3>
            <table>
              <thead>
                <tr><th>Kode</th><th>Rekening</th><th>Akad</th><th>Sisa Kewajiban</th><th>Cicilan/Bln</th><th>Progress</th><th>Aksi</th></tr>
              </thead>
              <tbody>
                {finList.map(f => (
                  <tr key={f.id}>
                    <td><code>{f.kode_pembiayaan}</code></td>
                    <td>{f.nomor_rekening}</td>
                    <td>{f.jenis_akad}</td>
                    <td>Rp {Number(f.sisa_kewajiban).toLocaleString('id-ID')}</td>
                    <td>Rp {Number(f.angsuran_per_bulan).toLocaleString('id-ID')}</td>
                    <td>{f.angsuran_terbayar}/{f.tenor_bulan} ({f.status})</td>
                    <td>
                      {f.status !== 'LUNAS' && (
                        <button className="btn btn-sm" onClick={() => handleBayarAngsuran(f.id)}>Bayar Angsuran</button>
                      )}
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {tab === 'mutasi' && (
        <div className="grid2">
          <div className="card">
            <h3>Notifikasi Nasabah (NATS JetStream Consumer)</h3>
            {notifList.length === 0 ? <p style={{ fontSize: '13px' }}>Belum ada notifikasi dari event NATS.</p> : notifList.map(n => (
              <div key={n.id} style={{ padding: '10px', borderBottom: '1px solid #e2e8f0', fontSize: '13px' }}>
                <strong>{n.judul}</strong>
                <p style={{ margin: '4px 0' }}>{n.pesan}</p>
                <code>Trace ID: {n.trace_id}</code>
              </div>
            ))}
          </div>

          <div className="card">
            <h3>Mutasi Rekening (Subjek NATS: bank.transaksi.dibuat)</h3>
            <table>
              <thead>
                <tr><th>Trx ID</th><th>Rekening</th><th>Akad</th><th>Jenis</th><th>Nominal</th><th>Saldo Akhir</th><th>Trace ID</th></tr>
              </thead>
              <tbody>
                {mutasiList.map(m => (
                  <tr key={m.trx_id}>
                    <td><code>{m.trx_id}</code></td>
                    <td>{m.nomor_rekening}</td>
                    <td>{m.jenis_akad}</td>
                    <td>{m.jenis_transaksi}</td>
                    <td>Rp {Number(m.nominal).toLocaleString('id-ID')}</td>
                    <td>Rp {Number(m.saldo_akhir).toLocaleString('id-ID')}</td>
                    <td><code>{m.trace_id}</code></td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      )}

      {tab === 'audit' && (
        <div className="card">
          <h3>Audit Trail Terdistribusi (Append-Only — Dilindungi Trigger & RBAC PostgreSQL)</h3>
          <div style={{ maxWidth: '380px', marginBottom: '12px' }}>
            <input placeholder="Filter berdasarkan Trace ID (misal: trc-...)" value={traceFilter} onChange={e => setTraceFilter(e.target.value)} />
          </div>
          <table>
            <thead>
              <tr><th>When</th><th>Trace ID</th><th>Service</th><th>Who</th><th>From Where</th><th>Action</th><th>Before</th><th>After</th><th>Outcome</th></tr>
            </thead>
            <tbody>
              {filteredAudit.map((a, idx) => (
                <tr key={`${a.service_name}-${a.audit_id}-${idx}`}>
                  <td>{new Date(a.when_at).toLocaleTimeString('id-ID')}</td>
                  <td><code>{a.trace_id}</code></td>
                  <td><code>{a.service_name}</code></td>
                  <td>{a.actor_who}</td>
                  <td>{a.from_where}</td>
                  <td><strong>{a.action}</strong><br /><small>{a.reason}</small></td>
                  <td><code>{JSON.stringify(a.data_before)}</code></td>
                  <td><code>{JSON.stringify(a.data_after)}</code></td>
                  <td><strong>{a.outcome}</strong></td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
    </div>
  );
}
