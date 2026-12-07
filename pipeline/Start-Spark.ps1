$ErrorActionPreference = 'Stop'
# Launcher: runs the real script in the Docker folder.
& (Join-Path $PSScriptRoot 'Docker\Start-Spark.ps1')
