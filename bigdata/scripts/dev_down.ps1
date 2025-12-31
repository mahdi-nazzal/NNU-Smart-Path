# docker compose -f docker/docker-compose.yml --env-file docker/.env down -v
$repoRoot = Resolve-Path (Join-Path $PSScriptRoot "..")
$compose  = Join-Path $repoRoot "docker\docker-compose.yml"
$envFile  = Join-Path $repoRoot "docker\.env"

docker compose -f $compose --env-file $envFile down -v
