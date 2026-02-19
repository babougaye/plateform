#!/bin/bash

echo "��� Fix des problèmes Docker..."

# Arrêter tous les conteneurs
docker-compose down -v

# Nettoyer Docker
docker system prune -f

# Tenter de pull les images manuellement
docker pull postgres:15-alpine
docker pull mongo:6-jammy
docker pull minio/minio:latest
docker pull bitnami/spark:3.5.0

# Relancer
docker-compose up -d

echo "✅ Fix terminé, vérifiez l'état avec docker-compose ps"
