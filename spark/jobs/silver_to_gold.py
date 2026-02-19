from pyspark.sql import SparkSession
from pyspark.sql.functions import *
from pyspark.sql.window import Window
import logging

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def create_spark_session():
    return SparkSession.builder \
        .appName("Silver to Gold") \
        .config("spark.hadoop.fs.s3a.endpoint", "http://minio:9000") \
        .config("spark.hadoop.fs.s3a.access.key", "minioadmin") \
        .config("spark.hadoop.fs.s3a.secret.key", "minioadmin123") \
        .config("spark.hadoop.fs.s3a.path.style.access", "true") \
        .config("spark.sql.adaptive.enabled", "true") \
        .getOrCreate()

def create_kpi_quotidiens(orders_df):
    """Création des KPIs quotidiens"""
    return orders_df \
        .groupBy("order_date") \
        .agg(
            countDistinct("order_id").alias("nb_commandes"),
            countDistinct("customer_id").alias("nb_clients_acheteurs"),
            sum("total_amount").alias("chiffre_affaires"),
            avg("total_amount").alias("panier_moyen"),
            sum("quantity").alias("nb_produits_vendus")
        ) \
        .withColumn("date", to_date(col("order_date")))

def create_kpi_produits(orders_df, products_df):
    """Analyse des performances produits"""
    return orders_df \
        .join(products_df.select("product_id", "category", "product_name"), "product_id") \
        .groupBy("product_id", "category", "product_name") \
        .agg(
            countDistinct("order_id").alias("nb_commandes"),
            sum("quantity").alias("quantite_vendue"),
            sum(col("quantity") * col("unit_price")).alias("chiffre_affaires"),
            avg("unit_price").alias("prix_moyen_vente")
        ) \
        .withColumn("rank_category", 
                    row_number().over(Window.partitionBy("category").orderBy(desc("chiffre_affaires"))))

def create_kpi_clients(customers_df, orders_df):
    """Segmentation RFM (Récence, Fréquence, Montant)"""
    
    # Date de référence (dernière commande)
    max_date = orders_df.agg(max("order_date")).collect()[0][0]
    
    # Agrégation par client
    rfm = orders_df \
        .groupBy("customer_id") \
        .agg(
            datediff(lit(max_date), max("order_date")).alias("recence"),
            countDistinct("order_id").alias("frequence"),
            sum("total_amount").alias("montant")
        )
    
    # Ajout des scores RFM
    return rfm \
        .withColumn("score_recence",
                    when(col("recence") < 30, 4)
                    .when(col("recence") < 60, 3)
                    .when(col("recence") < 90, 2)
                    .otherwise(1)) \
        .withColumn("score_frequence",
                    when(col("frequence") > 10, 4)
                    .when(col("frequence") > 5, 3)
                    .when(col("frequence") > 2, 2)
                    .otherwise(1)) \
        .withColumn("score_montant",
                    when(col("montant") > 1000, 4)
                    .when(col("montant") > 500, 3)
                    .when(col("montant") > 100, 2)
                    .otherwise(1)) \
        .withColumn("rfm_score", col("score_recence") + col("score_frequence") + col("score_montant")) \
        .withColumn("segment_client",
                    when(col("rfm_score") >= 10, "Champions")
                    .when(col("rfm_score") >= 8, "Loyaux")
                    .when(col("rfm_score") >= 6, "Potentiels")
                    .when(col("rfm_score") >= 4, "Nouveaux")
                    .otherwise("Perdus"))

def create_kpi_conversion(sessions_df, orders_df):
    """Analyse des taux de conversion"""
    
    # Agrégation des sessions par utilisateur
    sessions_agg = sessions_df \
        .groupBy("user_id") \
        .agg(
            count("session_id").alias("nb_sessions"),
            avg("session_duration").alias("duree_moyenne_session")
        )
    
    # Jointure avec les commandes
    conversion = sessions_agg \
        .join(orders_df.select("customer_id").distinct(), 
              sessions_agg.user_id == orders_df.customer_id, "left_anti") \
        .withColumn("a_achete", col("customer_id").isNotNull()) \
        .groupBy("a_achete") \
        .agg(
            count("user_id").alias("nb_utilisateurs"),
            avg("nb_sessions").alias("nb_sessions_moyen"),
            avg("duree_moyenne_session").alias("duree_moyenne")
        )
    
    return conversion

def main():
    spark = create_spark_session()
    
    try:
        silver_path = "s3a://ecommerce/silver/"
        gold_path = "s3a://ecommerce/gold/"
        
        # Lecture des données Silver
        logger.info("Lecture des données Silver...")
        orders_df = spark.read.parquet(f"{silver_path}orders")
        products_df = spark.read.parquet(f"{silver_path}products")
        customers_df = spark.read.parquet(f"{silver_path}customers")
        sessions_df = spark.read.parquet(f"{silver_path}user_sessions")
        
        # Création des datasets Gold
        logger.info("Création des KPIs quotidiens...")
        kpi_quotidiens = create_kpi_quotidiens(orders_df)
        
        logger.info("Création des KPIs produits...")
        kpi_produits = create_kpi_produits(orders_df, products_df)
        
        logger.info("Création de la segmentation RFM...")
        kpi_clients = create_kpi_clients(customers_df, orders_df)
        
        logger.info("Création des KPIs de conversion...")
        kpi_conversion = create_kpi_conversion(sessions_df, orders_df)
        
        # Sauvegarde en couche Gold
        logger.info("Sauvegarde en couche Gold...")
        
        kpi_quotidiens.write \
            .mode("overwrite") \
            .format("parquet") \
            .partitionBy("date") \
            .save(f"{gold_path}kpi_quotidiens")
        
        kpi_produits.write \
            .mode("overwrite") \
            .format("parquet") \
            .partitionBy("category") \
            .save(f"{gold_path}kpi_produits")
        
        kpi_clients.write \
            .mode("overwrite") \
            .format("parquet") \
            .partitionBy("segment_client") \
            .save(f"{gold_path}rfm_segmentation")
        
        kpi_conversion.write \
            .mode("overwrite") \
            .format("parquet") \
            .save(f"{gold_path}kpi_conversion")
        
        logger.info("Transformation Silver → Gold terminée avec succès")
        
        # Export en format CSV pour BI (optionnel)
        kpi_quotidiens.coalesce(1) \
            .write \
            .mode("overwrite") \
            .option("header", "true") \
            .csv(f"{gold_path}exports/kpi_quotidiens_csv")
        
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
