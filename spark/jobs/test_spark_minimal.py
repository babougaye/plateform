from pyspark.sql import SparkSession

print("��� Démarrage du test Spark...")

# Créer une session Spark
spark = SparkSession.builder \
    .appName("Test Minimal") \
    .master("local[*]") \
    .getOrCreate()

print("✅ Session Spark créée")

# Créer un DataFrame simple
data = [("test", 1)]
df = spark.createDataFrame(data, ["col1", "col2"])
df.show()

print(f"✅ Test réussi: {df.count()} ligne")
spark.stop()
