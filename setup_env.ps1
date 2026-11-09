$ErrorActionPreference = "Stop"

Write-Host "1. Creating local folders (jars, warehouse, outputs, data/e-commerce_archive)..." -ForegroundColor Cyan
New-Item -ItemType Directory -Force -Path ".\jars", ".\warehouse", ".\outputs", ".\data\e-commerce_archive" | Out-Null

$icebergJar = ".\jars\iceberg-spark-runtime-3.5_2.12-1.5.2.jar"
$icebergUrl = "https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/1.5.2/iceberg-spark-runtime-3.5_2.12-1.5.2.jar"

if (-not (Test-Path $icebergJar)) {
    Write-Host "2. Downloading Apache Iceberg Spark 3.5 Runtime JAR into .\jars\..." -ForegroundColor Cyan
    Invoke-WebRequest -Uri $icebergUrl -OutFile $icebergJar
} else {
    Write-Host "2. Iceberg JAR already exists in .\jars\." -ForegroundColor Green
}

Write-Host "`nSetup complete! Place the 4 Kaggle CSV files inside .\data\e-commerce_archive\ before starting Docker." -ForegroundColor Green
