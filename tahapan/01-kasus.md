# Evaluasi kasus dan definisi masalah

**Judul:** Analisis Pola Spasial dan Temporal Gempa Bumi di Indonesia dan Sekitarnya serta Klasifikasi Magnitudo M ≥ 5 Menggunakan PySpark dan Streamlit.

Katalog pendahuluan BMKG mencatat waktu, episentrum, kedalaman, dan magnitudo kejadian. Meringkas katalog secara konsisten membantu pembaca menafsirkan variasi antarperiode dan wilayah serta mengenali dampak komposisi katalog. [Pusat bantuan RepoGempa BMKG](https://repogempa.bmkg.go.id/help)

| ID | Jenis | Pertanyaan analisis | KPI |
|---|---|---|---|
| Q1 | Deskriptif | Bagaimana jumlah peristiwa yang tercatat berubah menurut waktu, kelas magnitudo, kelas kedalaman, dan sel geografis? | Jumlah tahunan dan bulanan, distribusi per kelas, jumlah kejadian per sel 1° × 1° |
| Q2 | Diagnostik | Bagaimana proporsi kejadian M ≥ 5 bervariasi menurut kelas kedalaman dan sel, serta bagaimana asosiasi kedalaman dengan magnitudo berbeda menurut tipe magnitudo? | Pembilang M ≥ 5, penyebut, proporsi dan korelasi Pearson per tipe |
| Q3 | Prediktif | Seberapa baik regresi logistik membedakan kejadian tercatat M ≥ 5 dari M < 5 menggunakan lokasi dan kedalaman pada data periode yang lebih baru? | PR-AUC, ROC-AUC, precision, recall, F1, matriks kebingungan dan perbandingan terhadap kelas mayoritas |

Hasil ditujukan untuk eksplorasi data dan evaluasi mutu katalog. Klasifikasi menggunakan parameter kejadian yang sudah tercatat. Penentuan waktu, lokasi, atau intensitas gempa mendatang berada di luar cakupan.

Jalur B memakai PySpark lokal untuk skema eksplisit, agregasi SQL, partisi Parquet berdasarkan tahun, dan MLlib. Snapshot ini dapat dianalisis pada satu mesin. Desain partisi dan kolom mendukung pengolahan batch yang bertambah serta migrasi ke klaster jika volume atau kuota lokal menjadi kendala. Eksekusi lokal menggunakan perangkat dan penyimpanan yang tersedia tanpa biaya komputasi cloud. Syarat volume mata kuliah tetap dinilai dari ukuran data mentah dan jumlah baris yang terukur.
