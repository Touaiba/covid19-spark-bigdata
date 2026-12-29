$steps = @(
    "src.bronze.ingest_bronze",
    "src.silver.build_dimensions",
    "src.silver.build_facts",
    "src.silver.validate_silver"
)

foreach ($m in $steps) {
    Write-Host ">>> Execution : python -m $m" -ForegroundColor Cyan
    python -m $m
    if ($LASTEXITCODE -ne 0) {
        Write-Error "Echec sur $m (code $LASTEXITCODE)"
        exit $LASTEXITCODE
    }
}

Write-Host "=== PIPELINE P1 (BRONZE + SILVER + QA) TERMINE ===" -ForegroundColor Green
