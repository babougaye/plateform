from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit
import logging

# Configuration du logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def create_spark_session():
    """Création de la session Spark avec configuration MinIO"""
    return SparkSession.builder \
        .appName("Postgres to Bronze") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem") \
        .config("spark.sql.parquet.compression.codec", "snappy") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()

def ingest_table(spark, table_name, jdbc_url, connection_properties):
    """Ingestion d'une table PostgreSQL vers Bronze"""
    try:
        logger.info(f"Ingestion de la table: {table_name}")
        
        # Lecture de la table PostgreSQL
        df = spark.read.jdbc(
            url=jdbc_url,
            table=table_name,
            properties=connection_properties
        )
        
        # Ajout des métadonnées d'ingestion
        df = df.withColumn("ingestion_timestamp", current_timestamp()) \
               .withColumn("source", lit("postgresql")) \
               .withColumn("source_table", lit(table_name))
        
        # Écriture en format Parquet dans MinIO (couche Bronze)
        output_path = f"s3a://ecommerce/bronze/postgres/{table_name}"
        
        df.write \
          .mode("overwrite") \
          .format("parquet") \
          .partitionBy("ingestion_date") \
          .option("path", output_path) \
          .save()
        
        row_count = df.count()
        logger.info(f"Table {table_name}: {row_count} lignes ingérées")
        
        return row_count
        
    except Exception as e:
        logger.error(f"Erreur lors de l'ingestion de {table_name}: {str(e)}")
        raise

def main():
    spark = create_spark_session()
    
    try:
        # Configuration JDBC
        jdbc_url = "jdbc:postgresql://postgres:5432/ecommerce"
        connection_properties = {
            "user": "admin",
            "password": "admin123",
            "driver": "org.postgresql.Driver",
            "fetchsize": "10000"
        }
        
        # Liste des tables à ingérer
        tables = ["customers", "products", "orders", "order_items"]
        
        total_rows = 0
        for table in tables:
            rows = ingest_table(spark, table, jdbc_url, connection_properties)
            total_rows += rows
        
        logger.info(f"Ingestion PostgreSQL terminée. Total: {total_rows} lignes")
        
        # Écriture d'un rapport d'ingestion
        report_df = spark.createDataFrame([(total_rows,)], ["total_rows"])
        report_df.write \
            .mode("overwrite") \
            .format("parquet") \
            .save("s3a://ecommerce/bronze/postgres/ingestion_report")
        
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
