# Identifikasi sumber

Snapshot `katalog_gempa_v2.tsv` merupakan kompilasi tab-separated dari katalog pendahuluan RepoGempa BMKG dengan solusi mekanisme fokus jika tersedia. Versi penelitian diidentifikasi melalui SHA-256 dan profil berkas. Cantumkan atribusi kompilasi dan sumber pengamatan BMKG sewaktu menggunakan ulang data. Lisensi kompilasi CC BY 4.0 dan ketentuan hulu dijelaskan oleh penerbit. [Repositori kompilasi](https://github.com/kekavigi/repo-gempa) · [Catatan sitasi](https://github.com/kekavigi/repo-gempa/blob/main/CITATION.cff) · [Lisensi data](https://github.com/kekavigi/repo-gempa/blob/main/LICENSE-DATA)

| Aspek 5V | Bukti yang dapat diaudit |
|---|---|
| Volume | Jumlah baris, byte, dan status ambang pada `hasil/profil_sumber.json`. |
| Velocity | Sumber menerima observasi pendahuluan dari InaTEWS. Snapshot tugas diproses sebagai satu batch. |
| Variety | 37 atribut terstruktur mencakup ID, waktu berzona, angka kontinu, hitungan, kategori, dan parameter mekanisme fokus. |
| Veracity | Status pendahuluan, heterogenitas skala magnitudo, dan ketersediaan atribut opsional diperiksa dengan log profil dan validasi. |
| Value | Deret waktu, grid episentrum, dan ukuran sampel memungkinkan eksplorasi katalog dan evaluasi perbedaan antarstrata. |

Nama bidang lokasi mengikuti label episentrum di katalog dan dapat mencakup kawasan sekitar Indonesia. Definisi operasional untuk skema dan istilah sektor tersedia pada dokumentasi hulu. [Pusat bantuan RepoGempa BMKG](https://repogempa.bmkg.go.id/help)
