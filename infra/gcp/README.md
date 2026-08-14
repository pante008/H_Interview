# GCP promotion path

SkyFlow is developed locally first. Promote when the pipeline is correct.

## Suggested GCP services

1. **GCS** buckets: `skyflow-bronze`, `skyflow-silver`, `skyflow-gold`
2. **Dataproc** (or Serverless Spark) for PySpark jobs
3. **Cloud Composer 2** for Airflow (same DAG callables; swap to Dataproc operators)
4. **BigQuery** dataset `skyflow_gold`
5. **Secret Manager** for DB/Kafka credentials
6. Optional: **Managed Kafka** / Confluent Cloud on GCP

## Env mapping

| Local | GCP |
|-------|-----|
| `LOCAL_DATA_ROOT/...` or `s3a://skyflow-bronze` | `gs://$GCS_BUCKET_BRONZE` |
| MinIO keys | ADC / service account |
| `jdbc:postgresql://...` | BigQuery connector / `spark-bigquery` |
| `local[*]` / `spark://spark-master:7077` | Dataproc cluster |

## First GCP checklist

- [ ] Create project + enable billing
- [ ] Enable APIs: Storage, Dataproc, Composer, BigQuery
- [ ] Create buckets + service account with least privilege
- [ ] Upload `src/` to GCS as job assets
- [ ] Point DAG spark-submit to DataprocCreateBatchOperator / DataprocSubmitJobOperator
- [ ] Load one real BTS month end-to-end
- [ ] Mirror gold tables into BigQuery (`fact_flight_operations`, route + delay-cause aggs)

Do **not** start with Composer on day 1 — validate transforms locally first.

## Cost notes (interview talking point)

- Dataproc: prefer ephemeral / serverless batches over always-on clusters
- BigQuery: partition facts on `fl_date`, cluster on `origin_airport`, `carrier_code`
- Kafka: keep retention short for replay demos; archive bronze in GCS for cheap history
