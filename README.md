# Analisis gempa bumi di Indonesia dan sekitarnya

Proyek ini memakai PySpark untuk mengolah `katalog_gempa_v2.tsv`, kompilasi katalog gempa dari RepoGempa BMKG. Dashboard Streamlit menampilkan hasilnya dan menyediakan filter tahun, magnitudo, kedalaman, serta lokasi.

## Yang dianalisis

- **Pola spasial** melihat sebaran dan konsentrasi gempa tercatat pada kotak peta 1° × 1°.
- **Pola temporal** melihat bagaimana jumlah gempa tercatat berubah dari tahun ke tahun.
- **Klasifikasi M ≥ 5** menggunakan lokasi dan kedalaman gempa yang sudah tercatat untuk memperkirakan apakah magnitudonya masuk kelas M ≥ 5 atau M < 5.

## Menjalankan dashboard Streamlit

Buka PowerShell dari folder proyek, lalu jalankan perintah berikut pada komputer ini.

```powershell
& 'D:\Conda\python.exe' -m streamlit run app.py
```

Buka [localhost:8501](http://localhost:8501) di browser.

Jika memakai instalasi Python lain, pasang dependensi dashboard pada instalasi tersebut.

```powershell
python -m pip install -r requirements.txt
python -m streamlit run app.py
```

Dashboard otomatis membaca `hasil/dashboard_events.csv.gz`. Jika halaman meminta data, unggah salinan berkas ekspor tersebut melalui formulir yang ditampilkan.
