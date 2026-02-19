# Data Platform E-commerce

## 📋 Description
Solution complète de data plateforme pour l'e-commerce avec architecture Medallion (Bronze, Silver, Gold) utilisant Docker, Spark, MinIO, et plusieurs sources de données.

## 🏗️ Architecture
- **Sources de données** : PostgreSQL, MongoDB, API REST
- **Ingestion** : Apache Spark
- **Stockage** : MinIO (Data Lake)
- **Traitement** : Spark (transformations)
- **Orchestration** : Docker Compose, Airflow
- **Visualisation** : Marimo Notebooks

## 🚀 Démarrage rapide

### Prérequis
- Docker et Docker Compose
- Git
- 8GB RAM minimum

### Installation
```bash
git clone <votre-repo>
cd data-platform
chmod +x scripts/setup.sh
./scripts/setup.sh
