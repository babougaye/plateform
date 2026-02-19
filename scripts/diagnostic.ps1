# diagnostic.ps1
Write-Host "🔍 DIAGNOSTIC DE LA DATA PLATFORM" -ForegroundColor Cyan
Write-Host "=================================="

Write-Host "`n📦 CONTENEURS EN COURS :" -ForegroundColor Yellow
docker ps --format "table {{.Names}}\t{{.Status}}\t{{.Image}}"

Write-Host "`n🐍 PYTHON DANS SPARK :" -ForegroundColor Yellow
try {
    docker exec spark_master python3 --version
    docker exec spark_master pip3 list | findstr pyspark
} catch {
    Write-Host "❌ Python non trouvé dans Spark" -ForegroundColor Red
}

Write-Host "`n📁 FICHIERS D'INGESTION :" -ForegroundColor Yellow
docker exec spark_master ls -la /opt/spark/jobs/ingestion/

Write-Host "`n📊 MINIO BUCKETS :" -ForegroundColor Yellow
try {
    docker exec minio_storage mc ls local/
} catch {
    Write-Host "❌ MinIO non accessible" -ForegroundColor Red
}

Write-Host "`n✅ DIAGNOSTIC TERMINÉ" -ForegroundColor Green