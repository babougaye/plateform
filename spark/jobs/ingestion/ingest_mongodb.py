from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit, to_date
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def create_spark_session():
    return SparkSession.builder \
        .appName("MongoDB to Bronze") \
        .config("spark.mongodb.input.uri", "mongodb://admin:admin123@mongodb:27017/ecommerce") \
        .config("spark.mongodb.output.uri", "mongodb://admin:admin123@mongodb:27017/ecommerce") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.sql.parquet.compression.codec", "snappy") \
        .getOrCreate()

def ingest_collection(spark, collection_name):
    """Ingestion d'une collection MongoDB vers Bronze"""
    try:
        logger.info(f"Ingestion de la collection: {collection_name}")
        
        # Lecture de la collection MongoDB
        df = spark.read \
            .format("mongodb") \
            .option("database", "ecommerce") \
            .option("collection", collection_name) \
            .load()
        
        # Ajout des métadonnées
        df = df.withColumn("ingestion_timestamp", current_timestamp()) \
               .withColumn("source", lit("mongodb")) \
               .withColumn("source_collection", lit(collection_name)) \
               .withColumn("ingestion_date", to_date(current_timestamp()))
        
        # Écriture en Parquet dans MinIO
        output_path = f"s3a://ecommerce/bronze/mongodb/{collection_name}"
        
        # Gestion des champs complexes (arrays, structs)
        df.write \
          .mode("overwrite") \
          .format("parquet") \
          .option("mergeSchema", "true") \
          .option("path", output_path) \
          .save()
        
        row_count = df.count()
        logger.info(f"Collection {collection_name}: {row_count} documents ingérés")
        
        return row_count
        
    except Exception as e:
        logger.error(f"Erreur lors de l'ingestion de {collection_name}: {str(e)}")
        raise

def main():
    spark = create_spark_session()
    
    try:
        collections = ["user_sessions", "navigation_logs", "abandoned_carts"]
        
        total_docs = 0
        for collection in collections:
            docs = ingest_collection(spark, collection)
            total_docs += docs
        
        logger.info(f"Ingestion MongoDB terminée. Total: {total_docs} documents")
        
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
