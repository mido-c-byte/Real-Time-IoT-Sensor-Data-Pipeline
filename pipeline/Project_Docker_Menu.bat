@echo off
setlocal EnableExtensions DisableDelayedExpansion
title DEPI Project - Kafka Spark menu
set "PROJECT_ROOT=%~dp0"
set "PROJECT_BASE=%~dp0"
if "%PROJECT_BASE:~-1%"=="\" set "PROJECT_BASE=%PROJECT_BASE:~0,-1%"
set "COMPOSE_FILE=%PROJECT_ROOT%Docker\docker-compose.yml"
set "DOCKER_EXE="
if exist "%ProgramFiles%\Docker\Docker\resources\bin\docker.exe" set "DOCKER_EXE=%ProgramFiles%\Docker\Docker\resources\bin\docker.exe"
if not defined DOCKER_EXE if exist "%LOCALAPPDATA%\Programs\DockerDesktop\resources\bin\docker.exe" set "DOCKER_EXE=%LOCALAPPDATA%\Programs\DockerDesktop\resources\bin\docker.exe"
if not defined DOCKER_EXE for /f "delims=" %%D in ('where docker 2^>nul') do if not defined DOCKER_EXE set "DOCKER_EXE=%%D"

:Menu
cls
echo ==============================================================
echo   DEPI PROJECT - KAFKA AND SPARK MENU
echo ==============================================================
echo   1. Start everything
echo   2. Stop everything (keep data)
echo   3. Remove this project's Docker resources and generated data
echo   4. Run first-time setup check
echo   0. Exit
echo.
echo   Start All starts Kafka, Spark, and the CSV producer; configure SQL Server first.
echo   Producer rate: 1 row per second (about 28 hours for the full CSV).
echo   Power BI DirectQuery: localhost,1433 / ManufacturingIoT.
echo   Spark UI: http://localhost:8080   Kafka UI: http://localhost:8081
echo.
choice /C 12340 /N /M "Choose an option: "
if errorlevel 5 exit /b 0
if errorlevel 4 goto Setup
if errorlevel 3 goto RemoveProject
if errorlevel 2 goto StopAll
if errorlevel 1 goto StartAll
goto Menu

:Setup
if not exist "%PROJECT_ROOT%Setup-Project.ps1" (
  echo Setup-Project.ps1 was not found.
  goto Failed
)
powershell.exe -NoProfile -ExecutionPolicy Bypass -File "%PROJECT_ROOT%Setup-Project.ps1"
if errorlevel 1 goto Failed
goto Done

:StartAll
call :CheckFiles || goto Failed
call :EnsureDocker || goto Failed
echo Starting Kafka, Kafka UI, Spark master, and Spark worker...
"%DOCKER_EXE%" compose -f "%COMPOSE_FILE%" up -d --wait --wait-timeout 180 kafka kafka-ui spark-master spark-worker
if errorlevel 1 goto Failed
echo Ensuring Kafka topic machine_readings exists...
"%DOCKER_EXE%" compose -f "%COMPOSE_FILE%" exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --if-not-exists --topic machine_readings --partitions 3 --replication-factor 1
if errorlevel 1 goto Failed
if not exist "%PROJECT_ROOT%Data\parquet" mkdir "%PROJECT_ROOT%Data\parquet"
"%DOCKER_EXE%" compose -f "%COMPOSE_FILE%" exec -T -u 0 spark-master sh -c "mkdir -p /tmp/.ivy2 /opt/spark-checkpoints /opt/spark-parquet && chmod -R 0777 /tmp/.ivy2 /opt/spark-checkpoints /opt/spark-parquet"
if errorlevel 1 goto Failed
call :IsSparkRunning
if not errorlevel 1 goto StartProducer

echo Starting the managed Spark streaming job...
"%DOCKER_EXE%" compose -f "%COMPOSE_FILE%" up -d spark-job
if errorlevel 1 goto Failed
call :WaitForSpark
if errorlevel 1 (
  echo Spark did not register within 3 minutes. Recent job logs:
  "%DOCKER_EXE%" compose -f "%COMPOSE_FILE%" logs --tail 80 spark-job
  goto Failed
)

:StartProducer
echo Starting the CSV producer container...
"%DOCKER_EXE%" compose -f "%COMPOSE_FILE%" up -d --build producer
if errorlevel 1 goto Failed
"%DOCKER_EXE%" compose -f "%COMPOSE_FILE%" ps
echo.
echo Everything is started. Logs: docker compose -f "Docker\docker-compose.yml" logs -f spark-job producer
echo Kafka UI: http://localhost:8081   Spark UI: http://localhost:8080
goto Done

:StopAll
call :CheckCompose || goto Failed
call :CheckDocker || goto Failed
echo Stopping every container in this project. Volumes and generated data are kept.
"%DOCKER_EXE%" compose -f "%COMPOSE_FILE%" stop --timeout 30
if errorlevel 1 goto Failed
"%DOCKER_EXE%" compose -f "%COMPOSE_FILE%" ps
echo.
echo Closing Docker Desktop also stops containers from every other Docker project.
choice /C YN /N /M "Also close Docker Desktop? [Y/N]: "
if errorlevel 2 goto Done
"%DOCKER_EXE%" desktop stop
if errorlevel 1 goto Failed
goto Done

:RemoveProject
call :CheckCompose || goto Failed
call :EnsureDocker || goto Failed
echo.
echo THIS REMOVES this project's containers, network, Kafka data, Spark checkpoints,
echo generated Parquet output, cached Spark jars, and its local producer image.
echo Your source code, input CSV, .env, and Docker Desktop installation are kept.
echo Type DELETE to confirm this permanent project-data removal.
set "REMOVE_CONFIRM="
set /p "REMOVE_CONFIRM=Type DELETE to continue: "
if /I not "%REMOVE_CONFIRM%"=="DELETE" (
  echo Removal cancelled.
  goto Done
)
"%DOCKER_EXE%" compose -f "%COMPOSE_FILE%" down --volumes --rmi local --remove-orphans
if errorlevel 1 goto Failed
echo.
echo Kafka, Spark, and Kafka UI base images may be shared with other projects.
choice /C YN /N /M "Also remove those shared images? [Y/N]: "
if errorlevel 2 goto RemoveGenerated
"%DOCKER_EXE%" image rm apache/kafka:4.1.1 apache/spark:4.0.1 provectuslabs/kafka-ui:v0.7.2 python:3.13-slim
echo.

:RemoveGenerated
call :SafeRemove "%PROJECT_ROOT%Data\parquet" || goto Failed
call :SafeRemove "%PROJECT_ROOT%Docker\ivy-cache" || goto Failed
call :SafeRemove "%PROJECT_ROOT%Docker\spark-jars" || goto Failed
echo Project resources and generated output have been removed.
echo Docker Desktop itself and your project source files remain installed.
goto Done

:WaitForSpark
for /L %%I in (1,1,90) do (
  call :IsSparkRunning
  if not errorlevel 1 exit /b 0
  timeout /t 2 /nobreak >nul
)
exit /b 1

:IsSparkRunning
powershell.exe -NoProfile -Command "try { $s = Invoke-RestMethod -Uri 'http://127.0.0.1:8080/json/' -TimeoutSec 2; $a = @($s.activeapps | Where-Object { $_.name -eq 'iot-pipeline' -and $_.state -eq 'RUNNING' }); if ($a.Count -gt 0) { exit 0 } } catch {} ; exit 1" >nul 2>&1
exit /b %ERRORLEVEL%

:EnsureDocker
if not defined DOCKER_EXE (
  echo Docker CLI was not found. Install Docker Desktop or add docker.exe to PATH.
  exit /b 1
)
"%DOCKER_EXE%" info >nul 2>&1
if not errorlevel 1 exit /b 0
echo Starting Docker Desktop...
"%DOCKER_EXE%" desktop start >nul 2>&1
for /L %%I in (1,1,60) do (
  "%DOCKER_EXE%" info >nul 2>&1
  if not errorlevel 1 exit /b 0
  timeout /t 2 /nobreak >nul
)
echo Docker engine did not become ready within 2 minutes.
exit /b 1

:CheckDocker
if not defined DOCKER_EXE (
  echo Docker CLI was not found. Install Docker Desktop or add docker.exe to PATH.
  exit /b 1
)
"%DOCKER_EXE%" info >nul 2>&1
if errorlevel 1 (
  echo Docker Desktop is not running. Choose Start All first.
  exit /b 1
)
exit /b 0

:CheckFiles
call :CheckCompose || exit /b 1
if not exist "%PROJECT_ROOT%Docker\.env" (
  echo Docker\.env is missing.
  exit /b 1
)
if not exist "%PROJECT_ROOT%Data\smart_manufacturing_data_dirty.csv" (
  echo Input CSV is missing: %PROJECT_ROOT%Data\smart_manufacturing_data_dirty.csv
  exit /b 1
)
exit /b 0

:CheckCompose
if not exist "%COMPOSE_FILE%" (
  echo Compose file not found: %COMPOSE_FILE%
  exit /b 1
)
exit /b 0

:SafeRemove
set "TARGET_ABS="
for %%I in ("%~1") do set "TARGET_ABS=%%~fI"
set "ROOT_PREFIX=%PROJECT_BASE%\"
echo(%TARGET_ABS%| findstr /I /B /L /C:"%ROOT_PREFIX%" >nul
if errorlevel 1 (
  echo Refusing to remove a path outside this project: %TARGET_ABS%
  exit /b 1
)
if /I "%TARGET_ABS%"=="%PROJECT_BASE%" (
  echo Refusing to remove the project root.
  exit /b 1
)
if exist "%TARGET_ABS%" rmdir /S /Q "%TARGET_ABS%"
exit /b 0

:Failed
echo.
echo The action could not finish. Check the message above.
:Done
echo.
pause
goto Menu
