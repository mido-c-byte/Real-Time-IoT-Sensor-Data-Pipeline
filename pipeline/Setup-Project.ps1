# Preflight and first-run helper for the DEPI IoT pipeline.
# This script does not install software, change SQL Server settings, or start containers.
$ErrorActionPreference = 'Stop'
$projectRoot = $PSScriptRoot
$envExample = Join-Path $projectRoot 'Docker\.env.example'
$envFile = Join-Path $projectRoot 'Docker\.env'

Write-Host ''
Write-Host 'DEPI IoT Pipeline setup check' -ForegroundColor Cyan
Write-Host "Project folder: $projectRoot"
Write-Host ''

if (-not (Test-Path -LiteralPath $envExample)) {
    throw 'Docker\.env.example is missing. Restore it from the project handover.'
}

$createdEnv = $false
if (-not (Test-Path -LiteralPath $envFile)) {
    Copy-Item -LiteralPath $envExample -Destination $envFile
    $createdEnv = $true
    Write-Host 'Created Docker\.env from Docker\.env.example. Add your own SQL login and password before starting Spark.' -ForegroundColor Yellow
} else {
    Write-Host 'Docker\.env already exists; it was left unchanged.' -ForegroundColor Green
}

$requiredFiles = @(
    'Docker\docker-compose.yml',
    'Data\smart_manufacturing_data_dirty.csv',
    'SQL\00_create_database.sql',
    'SQL\01_create_star_warehouse.sql',
    'SQL\create_spark_sql_sink.sql',
    'SQL\02_create_sink_login.sql',
    'Project_Docker_Menu.bat'
)
$missingFiles = @()
foreach ($relativePath in $requiredFiles) {
    if (-not (Test-Path -LiteralPath (Join-Path $projectRoot $relativePath))) {
        $missingFiles += $relativePath
    }
}
if ($missingFiles.Count -gt 0) {
    Write-Host 'Missing project files:' -ForegroundColor Red
    $missingFiles | ForEach-Object { Write-Host "  - $_" -ForegroundColor Red }
} else {
    Write-Host 'Required project, dataset, SQL, and launcher files are present.' -ForegroundColor Green
}

$docker = Get-Command docker -ErrorAction SilentlyContinue
$dockerReady = $false
if ($docker) {
    $null = & $docker.Source info --format '{{.ServerVersion}}' 2>$null
    $dockerReady = ($LASTEXITCODE -eq 0)
}
if ($dockerReady) {
    Write-Host 'Docker CLI and Docker engine are available.' -ForegroundColor Green
} elseif ($docker) {
    Write-Host 'Docker is installed, but the engine is not responding. Start Docker Desktop, then rerun this script.' -ForegroundColor Yellow
} else {
    Write-Host 'Docker CLI was not found. Install Docker Desktop and reopen PowerShell.' -ForegroundColor Yellow
}

$sqlPortReady = $false
try {
    $sqlPortReady = Test-NetConnection -ComputerName '127.0.0.1' -Port 1433 -InformationLevel Quiet -WarningAction SilentlyContinue
} catch {
    $sqlPortReady = $false
}
if ($sqlPortReady) {
    Write-Host 'A service is listening on TCP port 1433.' -ForegroundColor Green
} else {
    Write-Host 'Nothing is listening on TCP 1433. Configure/start the chosen SQL Server instance before running the pipeline.' -ForegroundColor Yellow
}

$envLines = Get-Content -LiteralPath $envFile
$userLine = $envLines | Where-Object { $_ -match '^SQLSERVER_USER=' } | Select-Object -First 1
$passwordLine = $envLines | Where-Object { $_ -match '^SQLSERVER_PASSWORD=' } | Select-Object -First 1
$userValue = if ($userLine) { $userLine.Substring('SQLSERVER_USER='.Length).Trim() } else { '' }
$passwordValue = if ($passwordLine) { $passwordLine.Substring('SQLSERVER_PASSWORD='.Length).Trim() } else { '' }
$credentialsReady = $userValue -and $passwordValue -and
    ($userValue -notlike 'replace_with*') -and ($passwordValue -notlike 'replace_with*')
if ($credentialsReady) {
    Write-Host 'SQL credential fields are populated. Their values were not displayed.' -ForegroundColor Green
} else {
    Write-Host 'Edit Docker\.env and set SQLSERVER_USER and SQLSERVER_PASSWORD for this computer. Secret values are not displayed.' -ForegroundColor Yellow
}

Write-Host ''
Write-Host 'Next steps:' -ForegroundColor Cyan
Write-Host '1. In SSMS, run SQL\00_create_database.sql in master if ManufacturingIoT does not exist.'
Write-Host '2. In ManufacturingIoT, run SQL\01_create_star_warehouse.sql, then SQL\create_spark_sql_sink.sql.'
Write-Host '3. Set SQLSERVER_USER=spark_sink and choose a strong SQLSERVER_PASSWORD in Docker\.env.'
Write-Host '4. Put the same password in SQL\02_create_sink_login.sql and run it in SSMS.'
Write-Host '5. Configure SQL Server TCP 1433. This preflight does not change Windows/SQL security settings.'
Write-Host '6. Double-click Project_Docker_Menu.bat and choose 1 to start the pipeline.'
Write-Host '7. Open PowerBI\IoTMonitoring\IoTMonitoring.pbip and configure its DirectQuery source for this computer and ManufacturingIoT.'
Write-Host ''
Write-Host 'This script is a preflight helper only; it does not install software, execute SQL, alter firewall/authentication, or start Docker services.'