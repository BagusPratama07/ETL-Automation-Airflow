import os
import shutil
import time
from pyspark.sql import SparkSession, functions as F

# ================== KONFIGURASI ===================
INPUT_CSV   = "/opt/airflow/data/raw.csv"           # File input data mentah
OUTPUT_DIR  = "/opt/airflow/data/transformed_csv"   # Folder output hasil transformasi
TEMP_DIR    = "/opt/airflow/data/temp_spark_output" # Folder sementara untuk proses Spark
# ==================================================

def hapus_folder_jika_ada(path):
    """
    Hapus folder jika exists - untuk menghindari error Spark
    """
    if os.path.exists(path):
        shutil.rmtree(path, ignore_errors=True)
        print(f"Hapus folder: {path}")
        time.sleep(1)  # Tunggu sebentar untuk memastikan penghapusan selesai

def main():
    print("MEMULAI PROSES TRANSFORMASI DATA...")
    
    # ========== STEP 1: BERSIHKAN FOLDER OUTPUT ==========
    print("\n1. Membersihkan folder output...")
    hapus_folder_jika_ada(OUTPUT_DIR)
    hapus_folder_jika_ada(TEMP_DIR)
    
    # ========== STEP 2: INISIALISASI SPARK ==========
    print("\n2. Membuat Spark session...")
    spark = SparkSession.builder \
        .appName("Transformasi-Data-Crypto") \
        .config("spark.sql.session.timeZone", "UTC") \
        .getOrCreate()
    
    # ========== STEP 3: BACA DATA MENTAH ==========
    print(f"\n3. Membaca file CSV: {INPUT_CSV}")
    df = spark.read \
        .option("header", True) \
        .option("inferSchema", True) \
        .option("multiLine", True) \
        .csv(INPUT_CSV)
    
    print(f"Jumlah kolom: {len(df.columns)}")
    print(f"Sample data (5 baris pertama):")
    df.show(5)
    
    # ========== STEP 4: TRANSFORMASI DATA ==========
    print("\n4. Melakukan transformasi data...")
    
    # 4a. Isi deskripsi yang kosong dengan string kosong
    if "description" in df.columns:
        df = df.na.fill({"description": ""})
        print("Berhasil isi deskripsi kosong")
    
    # 4b. Konversi kolom tanggal ke format timestamp
    format_timestamp = "yyyy-MM-dd'T'HH:mm:ss'Z'"
    kolom_tanggal = ["publishedAt", "trending_date"]
    
    for kolom in kolom_tanggal:
        if kolom in df.columns:
            df = df.withColumn(
                kolom,
                F.coalesce(  # Coba format yang berbeda sampai berhasil
                    F.to_timestamp(kolom, format_timestamp),
                    F.to_timestamp(kolom, "yyyy-MM-dd'T'HH:mm:ss"),
                    F.to_timestamp(kolom, "yyyy-MM-dd")
                )
            )
            print(f"Berhasil konversi format tanggal: {kolom}")
    
    # Hitung total baris setelah cleaning
    total_baris = df.count()
    print(f"Total baris setelah cleaning: {total_baris:,}")
    
    # ========== STEP 5: SIMPAN KE TEMPORARY FOLDER ==========
    print(f"\n5. Menyimpan ke folder temporary: {TEMP_DIR}")
    df.coalesce(1) \
      .write \
      .mode("overwrite") \
      .option("header", True) \
      .option("quoteAll", True) \
      .csv(TEMP_DIR)
    
    print("Data berhasil ditulis ke temporary folder")
    
    # ========== STEP 6: PINDAHKAN KE FOLDER FINAL ==========
    print(f"\n6. Memindahkan ke folder final: {OUTPUT_DIR}")
    
    if os.path.exists(TEMP_DIR):
        # Hapus folder output lama jika ada
        hapus_folder_jika_ada(OUTPUT_DIR)
        
        # Pindahkan dari temp ke final
        shutil.move(TEMP_DIR, OUTPUT_DIR)
        print(f"Berhasil pindahkan ke: {OUTPUT_DIR}")
    else:
        raise Exception(f"Folder temporary tidak ditemukan: {TEMP_DIR}")
    
    # ========== STEP 7: VERIFIKASI HASIL ==========
    print(f"\n7. Verifikasi hasil transformasi...")
    
    # Cek file part yang dihasilkan Spark
    file_parts = [f for f in os.listdir(OUTPUT_DIR) if f.startswith("part-")]
    
    if file_parts:
        print(f"SUKSES! Dihasilkan {len(file_parts)} file part")
        print(f"Lokasi output: {OUTPUT_DIR}")
        print(f"File utama: {file_parts[0]}")
    else:
        print("Peringatan: Tidak ada file part yang dihasilkan")
    
    # ========== STEP 8: CLEANUP ==========
    print("\n8. Membersihkan resources...")
    spark.stop()
    print("Spark session dihentikan")
    
    print("\n" + "="*50)
    print("TRANSFORMASI DATA BERHASIL DILAKUKAN!")
    print("="*50)

if __name__ == "__main__":
    main()