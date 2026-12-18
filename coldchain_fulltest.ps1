# Cold chain - full batch pipeline test (Windows PowerShell 5.1)
# Run from the coldchain folder with the venv ACTIVATED and Docker Desktop running.
# Stops at the first failing stage and tells you which one. Logs go to .\logs\

$C = @("compose", "-f", "docker-compose.ingestion.yml", "-f", "docker-compose.spark.yml")
New-Item -ItemType Directory -Force logs | Out-Null

function Stage($name, $cmd) {
    Write-Host ""
    Write-Host "=== STAGE: $name ===" -ForegroundColor Cyan
    $log = "logs\$name.log"
    $global:LASTEXITCODE = 0
    & $cmd 2>&1 | Tee-Object -FilePath $log
    if ($LASTEXITCODE -ne 0) {
        Write-Host ""
        Write-Host "FAILED at stage: $name   (full log: $log)" -ForegroundColor Red
        exit 1
    }
    Write-Host "OK: $name" -ForegroundColor Green
}

Stage "01_infrastructure" { docker @C up -d }

# ---- clean slate (errors here are harmless: nothing to delete on a first run) ----
Write-Host ""
Write-Host "=== RESET (clean slate) ===" -ForegroundColor Cyan
docker @C rm -sf spark-bronze 2>&1 | Out-Null
foreach ($p in @("bronze/temperature", "silver/silver_mesures", "checkpoints/bronze_temperature",
                 "gold/gold_incidents_trajet", "gold/incident_state", "gold/gold_kpi_quotidien",
                 "gold/gold_risque_panne", "checkpoints/incident_detection")) {
    docker @C run --rm --entrypoint sh minio-init -c "mc alias set local http://minio:9000 minioadmin minioadmin123 >/dev/null; mc rm --recursive --force local/$p" 2>&1 | Out-Null
}
docker @C exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --delete --topic temperature_transport 2>&1 | Out-Null
Start-Sleep -Seconds 5
Stage "02_recreate_topic" { docker @C exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --topic temperature_transport --partitions 3 --replication-factor 1 }

Stage "03_generate_data" { python simulator/simulator.py --seed 42 --vehicules 8 --no-sleep --duration-h 168 --cycle-h 24 --start 2026-11-01T00:00:00Z --out historique.jsonl --truth verite_historique.jsonl }
Stage "04_replay_into_kafka" { python bridge/jsonl_to_kafka.py historique.jsonl --kafka 127.0.0.1:9092 }
Stage "05_bronze" { docker @C run --rm -e BRONZE_ONCE=1 spark-bronze }
Stage "06_silver" { docker @C run --rm -e FULL_RELOAD=1 spark-silver }
Stage "07_quality_check" { docker @C run --rm spark-controle }
Stage "08_streaming_incidents" { docker @C run --rm spark-student2-incidents }
Stage "09_gold_incidents" { docker @C run --rm spark-student2-gold-incidents }
Stage "10_gold_kpi" { docker @C run --rm spark-student2-gold-kpi }
Stage "11_ml_training" { docker @C run --rm spark-student2-ml }
Stage "12_ml_predict" { docker @C run --rm --no-deps spark-student2-predict }
Stage "13_validate_incidents" { docker @C run --rm spark-student2-validate-stream }

Write-Host ""
Write-Host "ALL STAGES PASSED" -ForegroundColor Green
Write-Host "Look at MinIO (http://localhost:9011): buckets bronze, silver, gold should now contain data."
