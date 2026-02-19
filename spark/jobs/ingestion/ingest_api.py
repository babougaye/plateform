from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit, from_json, col
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, FloatType, ArrayType
import requests
import pandas as pd
import json
from datetime import datetime
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

class APIIngestor:
    def __init__(self, spark):
        self.spark = spark
        self.api_base_url = "http://api_source:8000"
        self.api_key = "test123"
        
    def fetch_products(self):
        """Récupération des produits depuis l'API"""
        try:
            headers = {"api-key": self.api_key}
            response = requests.get(
                f"{self.api_base_url}/api/v1/products?limit=100",
                headers=headers
            )
            response.raise_for_status()
            
            data = response.json()
            products = data.get("products", [])
            
            # Conversion en DataFrame Spark
            df = self.spark.createDataFrame(products)
            
            # Ajout des métadonnées
            df = df.withColumn("ingestion_timestamp", current_timestamp()) \
                   .withColumn("source", lit("api")) \
                   .withColumn("endpoint", lit("/api/v1/products"))
            
            return df
            
        except Exception as e:
            logger.error(f"Erreur lors de la récupération des produits: {str(e)}")
            raise
    
    def fetch_metrics(self):
        """Récupération des métriques en temps réel"""
        try:
            headers = {"api-key": self.api_key}
            response = requests.get(
                f"{self.api_base_url}/api/v1/metrics",
                headers=headers
            )
            response.raise_for_status()
            
            metrics = response.json()
            
            # Création d'un DataFrame avec une seule ligne
            df = self.spark.createDataFrame([metrics])
            
            df = df.withColumn("ingestion_timestamp", current_timestamp()) \
                   .withColumn("source", lit("api")) \
                   .withColumn("endpoint", lit("/api/v1/metrics"))
            
            return df
            
        except Exception as e:
            logger.error(f"Erreur lors de la récupération des métriques: {str(e)}")
            raise
    
    def save_to_bronze(self, df, name):
        """Sauvegarde des données dans la couche Bronze"""
        try:
            output_path = f"s3a://ecommerce/bronze/api/{name}"
            
            df.write \
              .mode("overwrite") \
              .format("parquet") \
              .partitionBy("ingestion_date") \
              .option("path", output_path) \
              .save()
            
            logger.info(f"Données API {name} sauvegardées: {df.count()} lignes")
            
        except Exception as e:
            logger.error(f"Erreur lors de la sauvegarde: {str(e)}")
            raise

def main():
    spark = SparkSession.builder \
        .appName("API to Bronze") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .getOrCreate()
    
    try:
        ingestor = APIIngestor(spark)
        
        # Ingestion des produits
        products_df = ingestor.fetch_products()
        ingestor.save_to_bronze(products_df, "products")
        
        # Ingestion des métriques
        metrics_df = ingestor.fetch_metrics()
        ingestor.save_to_bronze(metrics_df, "realtime_metrics")
        
        logger.info("Ingestion API terminée avec succès")
        
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
api_mock
