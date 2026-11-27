# Wikipedia Real-Time Edit Monitor

[![Python](https://img.shields.io/badge/Python-3.10--3.12-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![Apache Spark](https://img.shields.io/badge/Apache%20Spark-4.1.3-E25A1C?style=flat-square&logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Apache Kafka](https://img.shields.io/badge/Apache%20Kafka-confluent--kafka-231F20?style=flat-square&logo=apachekafka&logoColor=white)](https://kafka.apache.org/)
[![Jupyter Notebook](https://img.shields.io/badge/Jupyter-Notebook-F37626?style=flat-square&logo=jupyter&logoColor=white)](https://jupyter.org/)

Pipeline pemantauan aktivitas penyuntingan Wikipedia secara hampir real-time untuk studi kasus UTS *Big Data & Predictive Analytics* (kelompok `priasoto2`). Sistem ini mengumpulkan aliran peristiwa dari Wikimedia EventStreams ke Apache Kafka, lalu mengolahnya dengan Apache Spark (RDD, DataFrame/SQL, dan Structured Streaming) untuk menganalisis halaman aktif, memisahkan kontribusi bot dan manusia, serta mendeteksi lonjakan penyuntingan.

## Prasyarat

- **Python**: 3.10–3.12 (tercatat pada prasyarat notebook; notebook juga tercatat dijalankan pada kernel Python 3.14.8).
- **Apache Kafka**: Broker aktif di PC Master dengan `advertised.listeners=<MASTER_IP>:9092`.
- **Apache Spark Standalone Cluster**: Versi `4.1.3` (Scala `2.13`), terdiri atas 1 Spark Master (`:7077`, UI `:8080`) dan Worker daemon berstatus `ALIVE` dengan versi minor Spark/Java/Python yang seragam.
- **Konektor Spark–Kafka**: `org.apache.spark:spark-sql-kafka-0-10_2.13:4.1.3` (disiapkan otomatis di Sel 6a Master, atau diisi manual melalui `PAKET_KAFKA` / `JAR_KAFKA`).
- **Port jaringan terbuka**: `9092` (broker Kafka), `7077` (Spark Master), `40000` (Spark driver), `40001` (block manager), serta UI `:8080` dan `:4040`.

## Instalasi

Pasang dependensi Python yang digunakan pada notebook Master dan Worker:

```bash
pip install confluent-kafka pyspark pandas matplotlib psutil
```

## Konfigurasi

Sesuaikan variabel konfigurasi pada **Sel 1** sebelum menjalankan notebook:

### Master (`Wikipedia_Realtime_Master_Steven.ipynb`)

| Variabel | Nilai bawaan | Fungsi |
|---|---|---|
| `KELOMPOK` | `"priasoto2"` | Prefix seluruh nama topic Kafka (`{KELOMPOK}-wiki-raw`, `-status`, `-hasil`, `-kontrol`, `-bench`) |
| `MASTER_IP` | `"192.168.18.58"` | Alamat IP PC Master (broker Kafka dan Spark Master) |
| `N_WORKER` | `3` | Jumlah PC Worker untuk jalur pembanding manual |
| `P_RAW` | `8` | Jumlah partisi topic mentah `{KELOMPOK}-wiki-raw` |
| `RETENSI_JAM` | `168` (`7 * 24`) | Lama retensi topic mentah (jam) |
| `KEY_MODE` | `"wiki"` | Mode partitioning key (`"wiki"`, `"halaman"`, atau `"acak"`) |
| `USER_AGENT` | `KuliahBigData-...` | Header `User-Agent` deskriptif untuk request SSE Wikimedia |
| `MODE_SPARK` | `"cluster"` | Mode Spark (`"cluster"` untuk Standalone, `"local"` untuk pembanding/streaming) |
| `HASH_SALT` | *(otomatis)* | Dibaca dari berkas lokal `.salt_{KELOMPOK}` untuk hashing IP anonim (jangan di-commit) |

### Worker (`Wikipedia_Realtime_Worker_*.ipynb`)

| Variabel | Nilai di repositori | Fungsi |
|---|---|---|
| `KELOMPOK` | `"priasoto2"` | Harus sama dengan konfigurasi Master |
| `NOMOR_WORKER` | `1` (Abil), `2` (Eggie), `3` (Richard) | Nomor urut Worker (`1`–`5`), harus unik per PC |
| `MASTER_IP` | `"192.168.18.58"` | Alamat IP PC Master (broker Kafka) |

## Cara Menjalankan

1. Jalankan broker Kafka pada PC Master (`:9092`) serta daemon Spark Standalone: Master (`:7077`, UI `:8080`) dan Worker. Pastikan seluruh Worker berstatus `ALIVE` di Spark Master UI.
2. Buka [Wikipedia_Realtime_Master_Steven.ipynb](Wikipedia_Realtime_Master_Steven.ipynb) di PC Master dan jalankan **Sel 1** untuk membuat topic Kafka serta mencatat `OFFSET_MULAI`.
3. *(Opsional)* Jika mengaktifkan jalur pembanding Worker manual (`JALANKAN_WORKER_MANUAL = True`), buka notebook Worker di masing-masing PC lalu jalankan **Sel 1 → 7**. Biarkan **Sel 7** (`loop_worker()`) terus berjalan untuk menerima perintah `SNAPSHOT`.
4. Di Master, jalankan **Sel 2 → 3** untuk menjalankan producer SSE latar belakang dan uji *decoupling* consumer, lalu jalankan **Sel 4 → 5** untuk membekukan rentang offset snapshot (`[OFFSET_MULAI, OFFSET_AKHIR)`).
5. Lanjutkan **Sel 6 → 13** di Master untuk menjalankan pemrosesan RDD, DataFrame/SQL, deteksi lonjakan 5 menit, Structured Streaming (window 1 menit, watermark 2 menit), serta menghasilkan dashboard dan laporan HTML di `laporan/<KELOMPOK>/`.
6. Jalankan **Sel 15** di Master untuk menghentikan producer SSE dan mengirim sinyal `BERHENTI` ke Worker.

## Arsitektur dan Isi Repositori

```text
Wikimedia EventStreams (SSE)
         │ HTTPS + User-Agent, pilih field, hash IP anonim
         ▼
Producer Python (PC Master) ──► Kafka: <KELOMPOK>-wiki-raw (8 partisi, key=wiki, retensi 7 hari)
                                         │
         ┌───────────────────────────────┼────────────────────────────────┐
         ▼                               ▼                                ▼
Spark Standalone Cluster          Spark Structured Streaming        Worker Notebook (opsional)
Master :7077 / UI :8080           Window 1m + Watermark 2m          Ekspor shard JSONL & RDD lokal
RDD + DataFrame/SQL               foreachBatch -> CSV & HTML        Pembanding manual Soal 2
```

### Berkas Notebook

| Berkas | Peran | Cakupan Utama |
|---|---|---|
| [Wikipedia_Realtime_Master_Steven.ipynb](Wikipedia_Realtime_Master_Steven.ipynb) | Master (PC Master) | Konfigurasi & topic Kafka (Sel 1), producer SSE & hash IP (Sel 2), uji *decoupling* (Sel 3), monitor Worker & snapshot (Sel 4–5), RDD & benchmark `reduceByKey`/`groupByKey`/`cache()` (Sel 6–8), DataFrame/SQL, deteksi lonjakan & `explain()` (Sel 9–10), Structured Streaming, checkpoint & dashboard/laporan HTML (Sel 11–13), shutdown (Sel 15) |
| [Wikipedia_Realtime_Worker_Abil.ipynb](Wikipedia_Realtime_Worker_Abil.ipynb) | Worker 1 (`abilhaz-w1`) | Consumer kontrol Kafka, ekspor partisi JSONL sesuai offset Master, pemrosesan Spark RDD lokal (`local[2]`), benchmark lokal, pengiriman hasil parsial, serta fungsi diagnosa (`Sel 1–9`) |
| [Wikipedia_Realtime_Worker_Eggie.ipynb](Wikipedia_Realtime_Worker_Eggie.ipynb) | Worker 2 (`Delta-w2`) | Konfigurasi Worker 2 dengan alur ekspor shard, Spark RDD lokal, benchmark, loop kontrol, dan diagnosa yang identik (`Sel 1–9`) |
| [Wikipedia_Realtime_Worker_Richard.ipynb](Wikipedia_Realtime_Worker_Richard.ipynb) | Worker 3 (`ruin-w3`) | Konfigurasi Worker 3 dengan alur ekspor shard, Spark RDD lokal, benchmark, loop kontrol, dan diagnosa yang identik (`Sel 1–9`) |

## Hasil dan Laporan

Artefak keluaran eksekusi kelompok `priasoto2` tersimpan di folder [priasoto2/](priasoto2/):

- **Laporan HTML (GitHub Pages):** [laporan_priasoto2.html](https://joenior.github.io/UTS_BigData/priasoto2/laporan_priasoto2.html)
- **Dashboard Streaming (GitHub Pages):** [dashboard.html](https://joenior.github.io/UTS_BigData/priasoto2/dashboard.html)
- **Ringkasan & Bukti JSON:** [ringkasan.json](priasoto2/ringkasan.json), `bukti_produksi.json`, `bukti_decoupling.json`, `bukti_distribusi.json`, `bukti_2_cluster.json`, `bukti_resource.json`
- **Data & Grafik:** hasil kueri CSV (`soal3_*.csv`, `soal4_progress*.csv`), snapshot JSONL ([priasoto2/snapshot/](priasoto2/snapshot/)), dan grafik PNG ([priasoto2/gambar/](priasoto2/gambar/))

## Kontributor

Kelompok `priasoto2`:

- **Steven** — [Wikipedia_Realtime_Master_Steven.ipynb](Wikipedia_Realtime_Master_Steven.ipynb)
- **Abil** — [Wikipedia_Realtime_Worker_Abil.ipynb](Wikipedia_Realtime_Worker_Abil.ipynb)
- **Eggie** — [Wikipedia_Realtime_Worker_Eggie.ipynb](Wikipedia_Realtime_Worker_Eggie.ipynb)
- **Richard** — [Wikipedia_Realtime_Worker_Richard.ipynb](Wikipedia_Realtime_Worker_Richard.ipynb)
