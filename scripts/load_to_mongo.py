# load.py - FIXED FULL DATA LOAD VERSION
# ==================================================

import os
import time
from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window
from pymongo import MongoClient
import pandas as pd

# ================== KONFIGURASI ===================
INPUT_CSV_DIR = "/opt/airflow/data/transformed_csv"
MONGO_URI = "mongodb+srv://mongodb:mongodb@bagus-coba.gu3hs7k.mongodb.net/"
DATABASE_NAME = "sample_mflix"
COLLECTION_NAME = "youtube_trending"
CHUNK_SIZE = 20000  # Process 20K records at a time
# ==================================================

def load_to_mongodb_full_fixed():
    """
    Fungsi untuk load FULL 404K+ records - FIXED VERSION
    """
    print("🚀 MEMULAI FULL DATA LOAD (404K+ RECORDS)...")
    
    # ========== STEP 1: BUAT SPARK SESSION ==========
    print("\n1. Membuat Spark session...")
    spark = SparkSession.builder \
        .appName("Full-Load-Fixed") \
        .config("spark.sql.session.timeZone", "UTC") \
        .getOrCreate()
    
    # ========== STEP 2: BACA DATA ==========
    print(f"\n2. Membaca data dari: {INPUT_CSV_DIR}")
    
    if not os.path.exists(INPUT_CSV_DIR):
        raise Exception(f"❌ Folder tidak ditemukan: {INPUT_CSV_DIR}")
    
    df_spark = spark.read \
        .option("header", True) \
        .option("inferSchema", True) \
        .csv(INPUT_CSV_DIR)
    
    total_rows = df_spark.count()
    print(f"   📊 Total data: {total_rows:,} baris")
    
    # ========== STEP 3: KONEKSI MONGODB ==========
    print("\n3. Koneksi ke MongoDB...")
    
    try:
        client = MongoClient(MONGO_URI, serverSelectionTimeoutMS=30000)
        client.admin.command('ping')
        print("   ✅ Koneksi MongoDB berhasil")
        
        db = client[DATABASE_NAME]
        collection = db[COLLECTION_NAME]
        
        print(f"   📁 Database: {DATABASE_NAME}")
        print(f"   📂 Collection: {COLLECTION_NAME}")
        
    except Exception as e:
        spark.stop()
        raise Exception(f"❌ Gagal koneksi ke MongoDB: {e}")
    
    # ========== STEP 4: BATCH PROCESSING - FIXED ==========
    print(f"\n4. Memproses {total_rows:,} records dalam batch ({CHUNK_SIZE} per batch)...")
    
    try:
        # Hapus data lama
        collection.delete_many({})
        print("   🗑️  Data lama dihapus")
        
        # Calculate number of chunks
        num_chunks = (total_rows + CHUNK_SIZE - 1) // CHUNK_SIZE
        print(f"   🔢 Jumlah batch: {num_chunks}")
        
        total_inserted = 0
        start_time = time.time()
        
        # METHOD 1: Using Window function for pagination
        print("   🔄 Menggunakan window function untuk pagination...")
        
        # Add row numbers
        window = Window.orderBy(F.monotonically_increasing_id())
        df_with_index = df_spark.withColumn("row_id", F.row_number().over(window))
        
        # Process each chunk
        for chunk_num in range(num_chunks):
            start_row = chunk_num * CHUNK_SIZE + 1
            end_row = (chunk_num + 1) * CHUNK_SIZE
            
            # Filter data for this chunk
            chunk_df = df_with_index.filter(
                (F.col("row_id") >= start_row) & (F.col("row_id") <= end_row)
            ).drop("row_id")
            
            # Convert to Pandas and insert
            chunk_pandas = chunk_df.toPandas()
            records = chunk_pandas.to_dict('records')
            
            if records:
                collection.insert_many(records)
                total_inserted += len(records)
                
                # Progress tracking
                elapsed_time = time.time() - start_time
                records_per_sec = total_inserted / elapsed_time if elapsed_time > 0 else 0
                progress = (chunk_num + 1) / num_chunks * 100
                
                print(f"   ✅ Batch {chunk_num + 1}/{num_chunks}: {len(records):,} records")
                print(f"      📈 Progress: {progress:.1f}% | Speed: {records_per_sec:.1f} records/sec")
            
            # Small delay
            time.sleep(0.5)
        
        # Final verification
        final_count = collection.count_documents({})
        elapsed_total = time.time() - start_time
        
        print(f"\n   📊 FINAL RESULTS:")
        print(f"      ✅ Total inserted: {total_inserted:,} records")
        print(f"      ✅ In MongoDB: {final_count:,} records")
        print(f"      ⏱️  Time elapsed: {elapsed_total:.1f} seconds")
        print(f"      🚀 Speed: {total_inserted/elapsed_total:.1f} records/second")
        
        if final_count == total_rows:
            print("      ✅ Data integrity verified!")
        else:
            print(f"      ⚠️  Data mismatch: Expected {total_rows:,}, Got {final_count:,}")
            
    except Exception as e:
        print(f"   ❌ Error: {e}")
        # Fallback to simple method
        print("   🔧 Fallback ke method sederhana...")
        try:
            simple_load_fallback(spark, collection, total_rows)
        except Exception as e2:
            spark.stop()
            client.close()
            raise Exception(f"❌ Semua method gagal: {e2}")
    
    # ========== STEP 5: CLEANUP ==========
    print("\n5. Membersihkan resources...")
    spark.stop()
    client.close()
    
    print("\n" + "="*60)
    print("🎉 FULL DATA LOAD KE MONGODB BERHASIL!")
    print("="*60)

def simple_load_fallback(spark, collection, total_rows):
    """
    Fallback method - load data dengan approach sederhana
    """
    print("   🔄 Menggunakan fallback method...")
    
    # Baca ulang data
    df = spark.read.option("header", True).csv(INPUT_CSV_DIR)
    
    # Load dalam beberapa bagian
    parts = 5  # Bagi jadi 5 bagian
    part_size = total_rows // parts
    
    for i in range(parts):
        start = i * part_size
        end = start + part_size if i < parts - 1 else total_rows
        
        # Ambil bagian data
        part_df = df.limit(end).subtract(df.limit(start))
        records = part_df.toPandas().to_dict('records')
        
        if records:
            collection.insert_many(records)
            print(f"   ✅ Part {i+1}/{parts}: {len(records):,} records")

# Alternative: Direct approach dengan memory management
def load_to_mongodb_direct():
    """
    Direct load dengan memory management
    """
    print("🚀 LOAD DIRECT DENGAN MEMORY MANAGEMENT...")
    
    spark = SparkSession.builder \
        .appName("Direct-Load") \
        .config("spark.sql.session.timeZone", "UTC") \
        .config("spark.driver.memory", "4g") \
        .config("spark.executor.memory", "4g") \
        .getOrCreate()
    
    # Baca data
    df = spark.read.option("header", True).csv(INPUT_CSV_DIR)
    total_rows = df.count()
    
    # Koneksi MongoDB
    client = MongoClient(MONGO_URI)
    collection = client[DATABASE_NAME][COLLECTION_NAME]
    
    # Hapus data lama
    collection.delete_many({})
    print("Data lama dihapus")
    
    print(f"Memproses {total_rows:,} records langsung...")
    
    try:
        # Coba load langsung (untuk data <= 500K biasanya OK)
        records = df.toPandas().to_dict('records')
        collection.insert_many(records)
        print(f"✅ Inserted {len(records):,} records langsung")
    except Exception as e:
        print(f"❌ Direct load failed: {e}")
        print("🔧 Falling back to chunk method...")
        
        # Fallback ke chunk method
        chunk_size = 50000
        for i in range(0, total_rows, chunk_size):
            chunk_df = df.limit(chunk_size).filter(F.monotonically_increasing_id() >= i)
            records = chunk_df.toPandas().to_dict('records')
            if records:
                collection.insert_many(records)
                print(f"✅ Chunk {i//chunk_size + 1}: {len(records):,} records")
    
    spark.stop()
    client.close()

if __name__ == "__main__":
    # Pilih salah satu:
    load_to_mongodb_full_fixed()  # Recommended - dengan window function
    # load_to_mongodb_direct()     # Alternative - direct dengan memory boost