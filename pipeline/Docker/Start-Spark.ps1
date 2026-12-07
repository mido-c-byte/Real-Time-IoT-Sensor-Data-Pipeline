$ErrorActionPreference = 'Stop'
$docker = (Get-Command docker -ErrorAction SilentlyContinue).Source
if (-not $docker) { $docker = Join-Path $env:LOCALAPPDATA 'Programs/DockerDesktop/resources/bin/docker.exe' }
if (-not (Test-Path $docker)) { throw 'Docker Desktop CLI was not found.' }
$env:Path = "$(Split-Path -Parent $docker);$env:Path"

# Lives in the Docker folder, next to docker-compose.yml.
Set-Location $PSScriptRoot

if (-not (Test-Path '.env')) {
    throw 'Docker\.env is missing. Copy .env.example to .env and paste the Power BI push URL (ask the dashboard owner).'
}

Write-Host 'Starting Kafka, Kafka UI, Spark master and Spark worker...' -ForegroundColor Cyan
& $docker compose up -d --wait kafka kafka-ui spark-master spark-worker
if ($LASTEXITCODE -ne 0) { throw 'Docker Compose failed or services did not become ready.' }

Write-Host 'Ensuring Kafka topic machine_readings exists...' -ForegroundColor Cyan
& $docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic machine_readings --partitions 3 --replication-factor 1
if ($LASTEXITCODE -ne 0) { throw 'Could not create Kafka topic machine_readings.' }

Write-Host 'Preparing writable folders (Ivy cache, checkpoints, Parquet output)...' -ForegroundColor Cyan
New-Item -ItemType Directory -Force -Path (Join-Path $PSScriptRoot '..\Data\parquet') | Out-Null
& $docker compose exec -T -u 0 spark-master sh -c "mkdir -p /tmp/spark-ivy /opt/spark-checkpoints /opt/spark-parquet && chmod -R 0777 /tmp/spark-ivy /opt/spark-checkpoints /opt/spark-parquet"
if ($LASTEXITCODE -ne 0) { throw 'Could not prepare writable folders inside spark-master.' }

$pbi = & $docker compose exec -T spark-master printenv POWERBI_PUSH_URL 2>$null
if ([string]::IsNullOrWhiteSpace($pbi) -or $pbi -like '*PASTE_YOUR*') {
    Write-Host 'WARNING: POWERBI_PUSH_URL is not set in Docker\.env. Spark will run and write Parquet, but nothing will reach Power BI.' -ForegroundColor Yellow
}

Write-Host ''
Write-Host 'NEXT: open a SECOND PowerShell window and run the producer:' -ForegroundColor Green
Write-Host '    cd "<project>\DEPI Project\Producer"' -ForegroundColor Green
Write-Host '    py producer.py' -ForegroundColor Green
Write-Host ''

Write-Host 'Submitting stream_clean.py to the Spark standalone cluster...' -ForegroundColor Cyan
& $docker compose exec spark-master /opt/spark/bin/spark-submit `
    --master 'spark://spark-master:7077' `
    --driver-memory 768m `
    --conf spark.jars.ivy=/tmp/spark-ivy `
    --packages org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1 `
    /opt/spark-apps/stream_clean.py

if ($LASTEXITCODE -ne 0) { throw 'Spark submission failed. Review the Spark error shown above.' }

