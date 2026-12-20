# Netfly Explorer

Aplikasi web **Dashboard & Katalog Eksplorasi Data Film serta Serial TV Global** berbasis **Python Flask**, **MongoDB (PyMongo)**, **Tailwind CSS**, dan **Chart.js**.

- **Live Demo (Vercel)**: https://netfly-lemon.vercel.app/

## Struktur Folder Web

```text
web/
├── app.py              # Entrypoint server Flask & routing halaman
├── db.py               # Koneksi MongoDB, TTL cache, index, & Aggregation Pipelines
├── requirements.txt    # Dependensi Python (Flask, pymongo, dnspython)
└── templates/          # Template HTML (base, dashboard, katalog, detail, 404)
```

## Menjalankan Secara Lokal

1. Pastikan MongoDB berjalan di `mongodb://localhost:27017` (atau set `MONGO_URI` ke MongoDB Atlas).
2. Install dependensi:
   ```powershell
   pip install -r web/requirements.txt
   ```
3. Jalankan server Flask:
   ```powershell
   python web/app.py
   ```
4. Buka `http://127.0.0.1:5000/` di browser (`/`, `/katalog`, `/detail/<show_id>`, `/api/health`).

## Deploy di Vercel

- Set **Root Directory** ke `web`
- Tambahkan Environment Variables:
  - `MONGO_URI`: Connection string MongoDB Atlas (`mongodb+srv://...`)
  - `MONGO_DB`: `db_bigdata_netflix`
  - `MONGO_COLLECTION`: `netflix_catalog`
