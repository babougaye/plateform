
from pyspark.sql import SparkSession

print("🚀 Test d'écriture dans MinIO...")

# Créer la session Spark avec configuration MinIO
spark = SparkSession.builder \
    .appName("Test MinIO Write") \
    .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
    .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
    .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123") \
    .config("spark.hadoop.fs.s3a.path.style.access", "true") \
    .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
    .getOrCreate()

# Créer un petit DataFrame
df = spark.range(10)
print("📊 DataFrame créé :")
df.show()

# Écrire dans MinIO
output_path = "s3a://ecommerce/bronze/test_write/"
df.write.mode("overwrite").parquet(output_path)
print(f"✅ Données écrites dans {output_path}")

# Vérifier la lecture
try:
    read_df = spark.read.parquet(output_path)
    count = read_df.count()
    print(f"✅ Lecture de vérification réussie : {count} lignes trouvées")
except Exception as e:
    print(f"❌ Erreur de lecture : {e}")

spark.stop()
