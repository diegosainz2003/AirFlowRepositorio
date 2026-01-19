from airflow import DAG
from airflow.sensors.filesystem import FileSensor
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta

default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="ejercicio6",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    description="Ejercicio 6",
    tags=["ejercicio6","sensor"],
) as dag:

    esperar_archivo = FileSensor(
        task_id="esperar_archivo",
        filepath="/opt/airflow/data/archivo_trigger.txt",
        poke_interval=10,
        timeout=200,
        mode="reschedule",
    )

    continuar_flujo = BashOperator(
        task_id="continuar_flujo",
        bash_command="echo 'El archivo existe, continuando el DAG'"
    )

    esperar_archivo >> continuar_flujo