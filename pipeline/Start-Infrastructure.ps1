$ErrorActionPreference = 'Stop'
$docker = (Get-Command docker -ErrorAction SilentlyContinue).Source
if (-not $docker) { $docker = Join-Path $env:LOCALAPPDATA 'Programs/DockerDesktop/resources/bin/docker.exe' }
if (-not (Test-Path $docker)) { throw 'Docker Desktop CLI was not found.' }
$env:Path = "$(Split-Path -Parent $docker);$env:Path"
Set-Location (Join-Path $PSScriptRoot 'Docker')

# Start the broker, its browser UI, and the Spark master.
& $docker compose up -d --wait kafka kafka-ui spark-master
if ($LASTEXITCODE -ne 0) { throw 'Docker Compose failed or Kafka did not become healthy.' }

Write-Host 'Creating Kafka topic machine_readings...' -ForegroundColor Cyan
& $docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic machine_readings --partitions 3 --replication-factor 1
if ($LASTEXITCODE -ne 0) { throw 'Could not create Kafka topic machine_readings.' }

& $docker compose ps
