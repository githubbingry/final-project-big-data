# Analisis gempa bumi Indonesia dan sekitarnya

**Analisis Pola Spasial dan Temporal Gempa Bumi di Indonesia dan Sekitarnya serta Klasifikasi Magnitudo M ≥ 5 Menggunakan PySpark dan Streamlit**

Proyek Jalur B ini mengolah katalog pendahuluan RepoGempa BMKG, menulis hasil analisis A1–A8 dengan Spark SQL dan MLlib, serta menyajikan delapan visual melalui Streamlit. Cakupan analisis adalah lintang −12°–8° dan bujur 93°–142° dengan kedua batas inklusif. Katalog mentah mencakup 176.384 kejadian dan 37 atribut dari November 2008 sampai Juli 2026.

Ukuran snapshot 30.993.175 byte dan 176.384 baris masih di bawah syarat PDF yaitu 500 MB atau 500.000 baris. Laporan mencatatnya sebagai studi awal. Registrasi dataset dan keputusan dosen perlu diselesaikan sebelum pengumpulan.

## Menjalankan proyek

Gunakan Python 3.11–3.12 dan JDK 17. Di Windows native, siapkan `winutils.exe` dan `hadoop.dll` yang kompatibel dengan Hadoop 3.3.x. Atur `HADOOP_HOME` ke folder induk `bin` dan tambahkan `bin` ke `PATH` sesi. WSL dengan JDK dan Python Linux juga dapat digunakan. [Panduan instalasi PySpark](https://spark.apache.org/docs/3.5.8/api/python/getting_started/install.html) · [Panduan alat Hadoop Windows](https://github.com/dotnet/spark/blob/main/docs/building/windows-instructions.md#pre-requisites)

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-spark.txt -r requirements.txt
$sumber = 'C:\Users\User\OneDrive\Documents\Kuliah\Semester 7\Big Data\Dataset\earthquake bmkg id\katalog_gempa_v2.tsv'
.\.venv\Scripts\python.exe -m gempa.run_pipeline --source $sumber
.\.venv\Scripts\python.exe -m streamlit run app.py
```

Pada Linux atau WSL, gunakan `python3 -m venv .venv`, `.venv/bin/python`, dan path TSV sesuai filesystem. Buka `http://localhost:8501` untuk melihat hasil lokal. PySpark bekerja pada `local[2]` secara default. `SPARK_MASTER` dapat diatur untuk lingkungan Spark lain. Hasil batch disimpan di `hasil/`, sedangkan TSV yang disalin dan lapisan Parquet disimpan di `data/`.

Untuk melihat dashboard dari workspace ini dengan hasil batch yang telah tersedia, jalankan `& 'D:\Conda\python.exe' -m streamlit run app.py` pada PowerShell. Perintah itu memakai instalasi Conda yang sudah memiliki Streamlit pada komputer ini.

| Tahap | Artefak dan titik masuk |
|---|---|
| 1. Evaluasi kasus | [`tahapan/01-kasus.md`](tahapan/01-kasus.md) memuat rumusan masalah, tiga pertanyaan, dan KPI. |
| 2. Identifikasi | [`tahapan/02-sumber.md`](tahapan/02-sumber.md), `python -m gempa.source $sumber`, dan `hasil/profil_sumber.json`. |
| 3. Akuisisi | `python -m gempa.acquire $sumber` menyalin dan memverifikasi snapshot serta menulis `hasil/akuisisi.json`. |
| 4. Ekstraksi | `python -m gempa.storage` menerapkan kotak studi, membangun staging Parquet, dan mencatat `hasil/ekstraksi.json`. |
| 5. Validasi | `python -m gempa.clean` menulis lapisan bersih dan `hasil/kualitas.json`. |
| 6. Representasi | `python -m gempa.features` membangun tabel analitik berpartisi tahun dan `hasil/representasi.json`. |
| 7. Analisis | `python -m gempa.run_pipeline --source $sumber` menjalankan tahap 3–7, menulis hasil A1–A8, benchmark, dan ekspor dashboard. |
| 8. Visualisasi | `python -m streamlit run app.py` membuka visualisasi dan filter. |
| 9. Pemanfaatan | Laporan sembilan bab, ringkasan eksekutif, daftar pustaka, dan lampiran ada di folder [`laporan/`](laporan/). |

Identitas snapshot ditetapkan dengan SHA-256 `b3796968fa29212f89b8817637d4701ed27487796b69b8dee6521913d2cd2f7f`. Untuk mereproduksi angka laporan, gunakan berkas dengan checksum yang sama. Atribusi data untuk Agapitus Keyka Vigiliant, *Earthquakes in Indonesia*, dan BMKG selaku penyedia pengamatan. Lisensi CC BY 4.0 berlaku untuk kompilasi. [Dataset DOI](https://doi.org/10.34740/kaggle/ds/1934565) · [Atribusi kompilasi](https://github.com/kekavigi/repo-gempa/blob/main/LICENSE-DATA) · [RepoGempa BMKG](https://repogempa.bmkg.go.id/help)

## Riwayat pengerjaan Git

| Tahap | Pesan commit |
|---|---|
| 1 | `docs: definisikan kasus, pertanyaan analisis, dan KPI` |
| 2 | `feat: identifikasi sumber dan audit karakteristik katalog` |
| 3 | `feat: arsipkan snapshot mentah dan log akuisisi` |
| 4 | `feat: ekstrak cakupan studi ke Parquet dengan PySpark` |
| 5 | `feat: validasi dan bersihkan peristiwa katalog` |
| 6 | `feat: bangun tabel analitik berpartisi tahun` |
| 7 | `feat: analisis katalog dan evaluasi model magnitudo` |
| 8 | `feat: sajikan dashboard Streamlit dengan delapan visual` |
| 9 | `docs: susun laporan, pemanfaatan hasil, dan panduan demo` |

Gunakan `git log --reverse --oneline` untuk melihat bukti setiap tahap. Repository tujuan adalah `githubbingry/final-project-big-data`. Setelah meninjau riwayat lokal, jalankan `git push -u origin main` dari akun dengan akses tulis.

Jika Git melaporkan `dubious ownership` pada workspace Windows ini, gunakan `git -c safe.directory=D:/VSCode/Python/final-project-big-data log --reverse --oneline`. Opsi yang sama dapat ditambahkan sebelum `status`, `commit`, atau `push` untuk perintah tersebut.

## Demo dan pengumpulan

- Presentasi 10 menit. Alokasikan sekitar dua menit untuk masalah dan bukti 5V, tiga menit untuk alur data dan validasi, tiga menit untuk temuan dan evaluasi model, serta dua menit untuk tindakan dan keterbatasan.
- Demo 3 menit. Buka dashboard, gunakan filter tahun dan kedalaman, perlihatkan sel dengan penyebut yang cukup, lalu bandingkan metrik uji model dan baseline.
- Tanya jawab 5 menit. Siapkan alasan pemilihan kotak studi, arti partisi Parquet, mengapa observasi Agustus 2013 tidak boleh ditafsirkan sebagai aktivitas nol, dan pemilihan ambang pada data validasi.
- Untuk akses dosen, jalankan `app.py` pada host akses institusi dengan ekspor batch. Streamlit Community Cloud dapat menjalankan kode dari GitHub dan menerima `hasil/dashboard_events.csv.gz` melalui pengunggah apabila ekspor belum ada pada host. Ekspor berisi catatan kejadian dan tersimpan lokal secara default. Uji akses dosen, rekam video demo, lalu masukkan URL dan identitas akademik ke sumber laporan sebelum mengekspor PDF. [Panduan deploy Streamlit](https://docs.streamlit.io/deploy/streamlit-community-cloud/deploy-your-app/deploy)
