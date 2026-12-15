from datetime import datetime

from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.cncf.kubernetes.operators.spark_kubernetes import SparkKubernetesOperator

with DAG(
    dag_id="spark_on_eks",
    start_date=datetime(2026, 12, 1),
    schedule="@daily",
    catchup=False,
    tags=["spark"],
):
    start = BashOperator(
        task_id="start",
        bash_command='echo "Starting the Spark pipeline"',
    )

    run_spark = SparkKubernetesOperator(
        task_id="run_spark_job",
        namespace="spark",
        application_file="spark-job.yaml",
        in_cluster=True,
        get_logs=True,
        delete_on_termination=True,
    )

    start >> run_spark
