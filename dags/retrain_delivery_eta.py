from datetime import datetime
from airflow.sdk import DAG
from airflow.providers.cncf.kubernetes.operators.job import KubernetesJobOperator
from kubernetes.client import models as k8s

with DAG(
    dag_id="retrain_delivery_eta",
    start_date=datetime(2026, 12, 1),
    schedule="@weekly",
    catchup=False,
    tags=["mlops"],
):
    retrain = KubernetesJobOperator(
        task_id="retrain_model",
        name="train-delivery-eta",
        namespace="mlflow",
        image="640168437569.dkr.ecr.us-east-1.amazonaws.com/delivery-eta-train:1.0.0",
        env_vars={
            "MLFLOW_TRACKING_URI": "http://mlflow.mlflow.svc.cluster.local:5000",
            "ROWS": "20000",
        },
        annotations={
            "instrumentation.opentelemetry.io/inject-python": "false",
            "instrumentation.opentelemetry.io/inject-java": "false",
            "instrumentation.opentelemetry.io/inject-nodejs": "false",
            "instrumentation.opentelemetry.io/inject-dotnet": "false",
        },
        container_resources=k8s.V1ResourceRequirements(
            requests={"cpu": "500m", "memory": "1Gi"},
            limits={"memory": "2Gi"},
        ),
        backoff_limit=0,
        ttl_seconds_after_finished=600,
        wait_until_job_complete=True,
        get_logs=False,
        in_cluster=True,
    )
