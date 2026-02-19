#!/bin/bash

echo "Ì∫Ä D√©ploiement de la Data Platform E-commerce"
echo "=============================================="

# Cr√©ation des r√©pertoires n√©cessaires
echo "Ì≥Å Cr√©ation des r√©pertoires..."
mkdir -p minio/data
mkdir -p postgres/data
mkdir -p mongodb/data
mkdir -p airflow/dags
mkdir -p airflow/logs

# Lancement des conteneurs
echo "Ì∞≥ Lancement des conteneurs Docker..."
docker-compose up -d

# Attente que les services soient pr√™ts
echo "‚è≥ Attente du d√©marrage des services..."
sleep 30

# Cr√©ation des buckets MinIO
echo "Ì≥¶ Cr√©ation des buckets MinIO..."
docker exec minio_storage mc alias set local http://localhost:9000 minioadmin minioadmin123
docker exec minio_storage mc mb local/ecommerce
docker exec minio_storage mc policy set public local/ecommerce

# Lancement des jobs d'ingestion
echo "Ì¥Ñ Lancement de l'ingestion PostgreSQL..."
docker exec spark-master spark-submit \
    --master spark://spark-master:7077 \
    --packages org.postgresql:postgresql:42.5.0,org.apache.hadoop:hadoop-aws:3.3.4 \
    /opt/bitnami/spark/jobs/ingestion/ingest_postgres.py

echo "Ì¥Ñ Lancement de l'ingestion MongoDB..."
docker exec spark-master spark-submit \
    --master spark://spark-master:7077 \
    --packages org.mongodb.spark:mongo-spark-connector_2.12:10.1.1,org.apache.hadoop:hadoop-aws:3.3.4 \
    /opt/bitnami/spark/jobs/ingestion/ingest_mongodb.py

echo "Ì¥Ñ Lancement de l'ingestion API..."
docker exec spark-master spark-submit \
    --master spark://spark-master:7077 \
    --packages org.apache.hadoop:hadoop-aws:3.3.4 \
    /opt/bitnami/spark/jobs/ingestion/ingest_api.py

# Transformation Bronze ‚Üí Silver
echo "Ì¥Ñ Transformation Bronze ‚Üí Silver..."
docker exec spark-master spark-submit \
    --master spark://spark-master:7077 \
    --packages org.apache.hadoop:hadoop-aws:3.3.4 \
    /opt/bitnami/spark/jobs/bronze_to_silver.py

# Transformation Silver ‚Üí Gold
echo "Ì¥Ñ Transformation Silver ‚Üí Gold..."
docker exec spark-master spark-submit \
    --master spark://spark-master:7077 \
    --packages org.apache.hadoop:hadoop-aws:3.3.4 \
    /opt/bitnami/spark/jobs/silver_to_gold.py

echo "‚úÖ D√©ploiement termin√© !"
echo ""
echo "Ì≥ä Acc√®s aux interfaces :"
echo "   - MinIO Console : http://localhost:9001"
echo "   - Spark Master : http://localhost:8080"
echo "   - Marimo Notebook : http://localhost:2718"
echo "   - Airflow : http://localhost:8081"
echo "   - API Mock : http://localhost:8000/docs"
echo ""
echo "Ì¥ë Identifiants par d√©faut :"
echo "   - MinIO : minioadmin / minioadmin123"
echo "   - PostgreSQL : admin / admin123"
echo "   - MongoDB : admin / admin123"
echo "   - Airflow : admin / admin"
