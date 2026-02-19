from pyspark.sql import SparkSession

print("Ì∫Ä Test Spark - D√©marrage...")

# Cr√©er une session Spark
spark = SparkSession.builder \
    .appName("Test Spark") \
    .master("local[*]") \
    .getOrCreate()

print("‚úÖ Session Spark cr√©√©e")

# Cr√©er un DataFrame simple
data = [("Jean", 25), ("Marie", 30), ("Pierre", 35)]
df = spark.createDataFrame(data, ["Nom", "Age"])

print("Ì≥ä DataFrame cr√©√©:")
df.show()

# Compter les lignes
count = df.count()
print(f"Nombre de lignes: {count}")

spark.stop()
print("‚úÖ Test termin√©")
