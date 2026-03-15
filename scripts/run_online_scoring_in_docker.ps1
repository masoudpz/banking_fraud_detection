# Run online scoring in Docker (Phase 4)

Set-Location (Join-Path $PSScriptRoot "..")

Write-Host "Running online scoring via Docker..." -ForegroundColor Cyan
Write-Host "Make sure Phase 3 has been re-run to refresh the logistic model artifact." -ForegroundColor Yellow
Write-Host "Press Ctrl+C to stop" -ForegroundColor Gray
docker compose --profile scoring run --rm online-scoring
