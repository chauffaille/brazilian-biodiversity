@echo off
setlocal
cd /d "%~dp0"
title Biodiversidade Brasileira - frontend

if not exist .env.local (
  echo [1/3] Creating .env.local from ..\.env ^(powerbi_ro password^)...
  powershell -NoProfile -ExecutionPolicy Bypass -Command "$p = ((Get-Content '..\.env' | Where-Object { $_ -like 'POSTGRES_POWERBI_PASSWORD=*' } | Select-Object -First 1) -split '=',2)[1]; Get-Content '.env.example' | ForEach-Object { if ($_ -like 'PGPASSWORD=*') { 'PGPASSWORD=' + $p } else { $_ } } | Set-Content '.env.local' -Encoding ascii"
) else (
  echo [1/3] .env.local already exists.
)

findstr /b "AIRFLOW_USER=" .env.local >nul 2>&1 || (
  echo      Adding Airflow API settings to .env.local...
  powershell -NoProfile -ExecutionPolicy Bypass -Command "$e = @{}; Get-Content '..\.env' | Where-Object { $_ -match '^[A-Z_]+=' } | ForEach-Object { $k,$v = $_ -split '=',2; $e[$k] = $v }; Add-Content '.env.local' -Encoding ascii -Value @('', 'AIRFLOW_URL=http://localhost:' + $e['AIRFLOW_HOST_PORT'], 'AIRFLOW_USER=' + $e['AIRFLOW_ADMIN_USER'], 'AIRFLOW_PASSWORD=' + $e['AIRFLOW_ADMIN_PASSWORD'])"
)

if not exist node_modules (
  echo [2/3] npm install...
  call npm install || goto :fail
) else (
  echo [2/3] node_modules already installed.
)

echo [3/3] Starting Next.js on http://localhost:3000  ^(Docker stack must be up: .\scripts\dev.ps1 up^)
call npm run dev
goto :eof

:fail
echo.
echo npm install failed. See the messages above.
pause
