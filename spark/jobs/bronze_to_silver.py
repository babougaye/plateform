from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.types import *
from pyspark.sql.window import Window
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def create_spark_session():
    return SparkSession.builder \
        .appName("Bronze to Silver") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .getOrCreate()

def clean_customers(df):
    """Nettoyage et enrichissement des données clients"""
    return df \
        .withColumn("email", lower(trim(col("email")))) \
        .withColumn("full_name", concat(col("first_name"), lit(" "), col("last_name"))) \
        .withColumn("email_domain", regexp_extract(col("email"), "@(.*)", 1)) \
        .withColumn("is_valid_email", col("email").rlike("^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\\.[a-zA-Z]{2,}$")) \
        .withColumn("customer_segment", 
                    when(col("total_orders").isNull() | (col("total_orders") == 0), "new")
                    .when(col("total_orders") < 5, "regular")
                    .otherwise("vip")) \
        .dropDuplicates(["customer_id"])

def clean_products(df):
    """Nettoyage et standardisation des produits"""
    return df \
        .withColumn("product_name", trim(col("product_name"))) \
        .withColumn("category", upper(trim(col("category")))) \
        .withColumn("price_category",
                    when(col("price") < 50, "low")
                    .when(col("price") < 200, "medium")
                    .when(col("price") < 500, "high")
                    .otherwise("premium")) \
        .withColumn("is_in_stock", col("stock_quantity") > 0) \
        .withColumn("stock_status",
                    when(col("stock_quantity") == 0, "out_of_stock")
                    .when(col("stock_quantity") < 10, "low_stock")
                    .when(col("stock_quantity") < 50, "medium_stock")
                    .otherwise("high_stock"))

def clean_orders(df):
    """Nettoyage et enrichissement des commandes"""
    return df \
        .withColumn("order_date", to_timestamp(col("order_date"))) \
        .withColumn("order_year", year(col("order_date"))) \
        .withColumn("order_month", month(col("order_date"))) \
        .withColumn("order_day", dayofmonth(col("order_date"))) \
        .withColumn("order_quarter", quarter(col("order_date"))) \
        .withColumn("is_weekend", dayofweek(col("order_date")).isin([1, 7])) \
        .withColumn("order_hour", hour(col("order_date"))) \
        .withColumn("time_of_day",
                    when(col("order_hour") < 6, "night")
                    .when(col("order_hour") < 12, "morning")
                    .when(col("order_hour") < 18, "afternoon")
                    .otherwise("evening"))

def process_user_sessions(df):
    """Traitement des sessions utilisateur"""
    return df \
        .withColumn("session_duration", 
                    when(col("end_time").isNotNull(), 
                         unix_timestamp(col("end_time")) - unix_timestamp(col("start_time")))) \
        .withColumn("has_purchase", col("purchase_count") > 0) \
        .withColumn("device_category",
                    when(col("device").isin(["mobile", "tablet"]), "mobile")
                    .otherwise("desktop"))

def main():
    spark = create_spark_session()
    
    try:
        # Lecture des données de la couche Bronze
        bronze_path = "s3a://ecommerce/bronze/"
        
        # Traitement des données clients
        logger.info("Traitement des clients...")
        customers_df = spark.read.parquet(f"{bronze_path}postgres/customers")
        customers_clean = clean_customers(customers_df)
        
        # Traitement des produits
        logger.info("Traitement des produits...")
        products_df = spark.read.parquet(f"{bronze_path}postgres/products")
        products_clean = clean_products(products_df)
        
        # Traitement des commandes
        logger.info("Traitement des commandes...")
        orders_df = spark.read.parquet(f"{bronze_path}postgres/orders")
        orders_clean = clean_orders(orders_df)
        
        # Traitement des sessions
        logger.info("Traitement des sessions...")
        sessions_df = spark.read.parquet(f"{bronze_path}mongodb/user_sessions")
        sessions_clean = process_user_sessions(sessions_df)
        
        # Enrichissement des commandes avec informations clients et produits
        logger.info("Création de la vue enrichie des commandes...")
        
        # Jointure avec les clients
        orders_enriched = orders_clean \
            .join(customers_clean.select("customer_id", "customer_segment", "city", "country"), 
                  "customer_id", "left") \
            .join(products_clean.select("product_id", "category", "price_category"), 
                  "product_id", "left")
        
        # Sauvegarde en couche Silver
        silver_path = "s3a://ecommerce/silver/"
        
        customers_clean.write \
            .mode("overwrite") \
            .format("parquet") \
            .partitionBy("customer_segment") \
            .save(f"{silver_path}customers")
        
        products_clean.write \
            .mode("overwrite") \
            .format("parquet") \
            .partitionBy("category", "price_category") \
            .save(f"{silver_path}products")
        
        orders_clean.write \
            .mode("overwrite") \
            .format("parquet") \
            .partitionBy("order_year", "order_month") \
            .save(f"{silver_path}orders")
        
        sessions_clean.write \
            .mode("overwrite") \
            .format("parquet") \
            .partitionBy("device_category", "has_purchase") \
            .save(f"{silver_path}user_sessions")
        
        orders_enriched.write \
            .mode("overwrite") \
            .format("parquet") \
            .partitionBy("order_year", "order_month") \
            .save(f"{silver_path}orders_enriched")
        
        logger.info("Transformation Bronze → Silver terminée avec succès")
        
        # Statistiques de contrôle
        logger.info(f"Clients: {customers_clean.count()}")
        logger.info(f"Produits: {products_clean.count()}")
        logger.info(f"Commandes: {orders_clean.count()}")
        logger.info(f"Sessions: {sessions_clean.count()}")
        
    finally:
        spark.stop()

if __name__ == "__main__":
    main()