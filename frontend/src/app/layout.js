import './globals.css';

export const metadata = {
  title: 'Bank Syariah Microservices — UTS Sistem Terdistribusi',
  description: 'Arsitektur Microservices 3-Node Tailscale dengan Traceability & Append-Only Audit Trail',
};

export default function RootLayout({ children }) {
  return (
    <html lang="id">
      <body>{children}</body>
    </html>
  );
}
