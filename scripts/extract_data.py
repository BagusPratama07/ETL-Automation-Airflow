import pandas as pd

# Membaca file CSV
df = pd.read_csv("/opt/airflow/data/P2M3_bagus_pratama_data_raw.csv", encoding='utf-8')

# Menyimpan sebagai raw.csv
df.to_csv("/opt/airflow/data/raw.csv", index=False)

# Menampilkan preview data
print(df.head())