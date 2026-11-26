#Requires -Version 7.0
Set-StrictMode -Version Latest
$ErrorActionPreference = 'Stop'

$VpsDir = Join-Path $PSScriptRoot '..' 'vps'
$EnvFile = Join-Path $VpsDir '.env'

if (-not (Test-Path $EnvFile)) {
    $Bytes = New-Object byte[] 18
    [System.Security.Cryptography.RandomNumberGenerator]::Fill($Bytes)
    $AdminKey = ([System.BitConverter]::ToString($Bytes) -replace '-', '').ToLowerInvariant()
    @(
        "ADMIN_KEY=$AdminKey"
        "PUBLIC_HOST=tg.yourdomain.com"
        "CARRIER=websocket-lanes"
    ) | Set-Content -Path $EnvFile -Encoding utf8NoBOM
    Write-Host "Generated $EnvFile with a random ADMIN_KEY." -ForegroundColor Yellow
    Write-Host "Edit PUBLIC_HOST in $EnvFile before exposing publicly." -ForegroundColor Yellow
}

Push-Location $VpsDir
try {
    docker compose up -d --build
    $KeyLine = (Get-Content $EnvFile | Where-Object { $_ -like 'ADMIN_KEY=*' } | Select-Object -First 1)
    $Key = $KeyLine -replace '^ADMIN_KEY=', ''
    Write-Host "`nTeleGate Rust VPS is running on 127.0.0.1:8080." -ForegroundColor Green
    Write-Host "Panel URL: https://<YOUR_DOMAIN>/$Key" -ForegroundColor Cyan
}
finally {
    Pop-Location
}
