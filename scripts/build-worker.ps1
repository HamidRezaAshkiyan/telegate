#Requires -Version 7.0
Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$WorkerDir = Join-Path $PSScriptRoot '..' 'worker'
Push-Location $WorkerDir
try {
    npm ci
    npm run typecheck
    npm test
    npm run build

    $OutFile = Join-Path $WorkerDir 'dist' 'worker.js'
    $SizeKb = [math]::Round((Get-Item $OutFile).Length / 1KB, 1)
    Write-Host "`nBuilt single-file Cloudflare Worker: $OutFile ($SizeKb KiB)" -ForegroundColor Green
}
finally {
    Pop-Location
}
