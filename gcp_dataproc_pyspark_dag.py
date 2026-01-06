# IMPORTACIÓN
import os
from dotenv import load_dotenv
from airflow import DAG
from airflow.utils.dates import days_ago
from airflow.providers.google.cloud.sensors.gcs import GCSObjectExistenceSensor
from airflow.providers.google.cloud.operators.dataproc import (
    DataprocClusterCreateOperator,
    DataprocClusterDeleteOperator,
    DataprocSubmitJobOperator,
)
from datetime import timedelta

load_dotenv()

# Variables 
PROJECT_ID = os.getenv("PROJECT_ID")
REGION = os.getenv("REGION")
CLUSTER_NAME = "pyspark-cluster-{{ ds_nodash }}"
BUCKET_NAME = os.getenv("BUCKET_NAME")
CSV_OBJECT = "daily/input_{{ ds }}.csv"

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="gcp_dataproc_pyspark_dag",
    default_args=default_args,
    schedule_interval="@daily",
    start_date=days_ago(1),
    catchup=False,
    tags=["gcp", "dataproc", "pyspark"],
) as dag:

    # 1. Sensor: espera archivo en GCS
    wait_for_csv = GCSObjectExistenceSensor(
        task_id="wait_for_daily_csv",
        bucket=BUCKET_NAME,
        object=CSV_OBJECT,
        poke_interval=300,        # 5 minutos
        timeout=43200,            # 12 horas
        mode="reschedule",
    )

    # 2. Crear cluster Dataproc
    create_cluster = DataprocClusterCreateOperator(
        task_id="create_dataproc_cluster",
        project_id=PROJECT_ID,
        cluster_name=CLUSTER_NAME,
        region=REGION,
        cluster_config={
            "master_config": {
                "num_instances": 1,
                "machine_type_uri": "n1-standard-2",
            },
            "worker_config": {
                "num_instances": 2,
                "machine_type_uri": "n1-standard-2",
            },
        },
    )

    # 3. Ejecutar PySpark
    pyspark_job = DataprocSubmitJobOperator(
        task_id="run_pyspark_job",
        project_id=PROJECT_ID,
        region=REGION,
        job={
            "placement": {
                "cluster_name": CLUSTER_NAME
            },
            "pyspark_job": {
                "main_python_file_uri": "gs://mi-bucket-scripts/pyspark_job.py",
                "args": [
                    f"gs://{BUCKET_NAME}/{CSV_OBJECT}"
                ],
            },
        },
    )

    # 4. Eliminar cluster
    delete_cluster = DataprocClusterDeleteOperator(
        task_id="delete_dataproc_cluster",
        project_id=PROJECT_ID,
        region=REGION,
        cluster_name=CLUSTER_NAME,
        trigger_rule="all_success",
    )

    # Dependencias
    wait_for_csv >> create_cluster >> pyspark_job >> delete_cluster