param(
    [ValidateSet("start", "stop")]
    [string]$Action = "start"
)

$ErrorActionPreference = "Stop"
$root = Split-Path $PSScriptRoot -Parent

function Assert-Docker([string]$Context) {
    if ($LASTEXITCODE -ne 0) { throw "Docker a échoué : $Context" }
}

if ($Action -eq "stop") {
    docker stop m1-bronze-live m1-silver-live 2>$null | Out-Null
    docker rm m1-bronze-live m1-silver-live 2>$null | Out-Null
    Write-Host "Consommateurs Bronze/Silver arrêtés."
    return
}

    docker rm -f m1-bronze-live m1-silver-live 2>$null | Out-Null

    docker run -d --name m1-bronze-live `
        --network projet-bigdata-binance_bigdata-net `
        -e MINIO_ROOT_USER=minioadmin `
        -e MINIO_ROOT_PASSWORD=minioadmin123 `
        -e MINIO_ENDPOINT=http://minio:9000 `
        -e KAFKA_BOOTSTRAP=kafka:9092 `
        -v "$root\spark_jobs:/opt/spark_jobs:ro" `
        lakehouse-spark:3.5.1 `
        /opt/spark/bin/spark-submit --master local[2] `
        --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
        --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
        /opt/spark_jobs/bronze_ingest.py | Out-Null
    Assert-Docker "démarrage Bronze"

    docker run -d --name m1-silver-live `
        --network projet-bigdata-binance_bigdata-net `
        -e MINIO_ROOT_USER=minioadmin `
        -e MINIO_ROOT_PASSWORD=minioadmin123 `
        -e MINIO_ENDPOINT=http://minio:9000 `
        -v "$root\spark_jobs:/opt/spark_jobs:ro" `
        lakehouse-spark:3.5.1 `
        /opt/spark/bin/spark-submit --master local[2] `
        --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
        --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
        /opt/spark_jobs/bronze_to_silver.py | Out-Null
    Assert-Docker "démarrage Silver"

    Write-Host "Consommateurs Bronze/Silver démarrés (m1-bronze-live, m1-silver-live)."
