# Windows equivalent of the Makefile targets:  .\scripts\dev.ps1 up
param(
    [Parameter(Position = 0)]
    [ValidateSet('help', 'env', 'build', 'up', 'down', 'down-volumes', 'logs', 'ps', 'init', 'smoke-test', 'stats', 'test')]
    [string]$Target = 'help'
)
$ErrorActionPreference = 'Stop'
Set-Location (Split-Path -Parent $PSScriptRoot)

switch ($Target) {
    'help'         { 'Targets: env build up down down-volumes logs ps init smoke-test stats test' }
    'env'          { if (-not (Test-Path .env)) { Copy-Item .env.example .env } }
    'build'        { docker compose build }
    'up'           { docker compose up -d --build --wait }
    'down'         { docker compose down }
    'down-volumes' { docker compose down -v }
    'logs'         { docker compose logs -f --tail=200 }
    'ps'           { docker compose ps --all }
    'init'         {
        docker compose exec -T postgres sh /docker-entrypoint-initdb.d/10_metadata_tables.sh
        docker compose run --rm minio-init
        docker compose run --rm airflow-init
    }
    'smoke-test'   { python scripts/smoke_test.py }
    'test'         { docker compose run --rm --no-deps -T --entrypoint python airflow-scheduler -m pytest -q -p no:cacheprovider /opt/airflow/tests }
    'stats'        { docker stats --no-stream --format "table {{.Name}}`t{{.MemUsage}}`t{{.MemPerc}}`t{{.CPUPerc}}" }
}
