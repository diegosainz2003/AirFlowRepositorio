from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG (
   dag_id = "ejercicio_3",
    start_date=datetime(2023, 1, 1),
    schedule_interval = "@daily",
    catchup=False,
    description = "Desarrollo Ejercicio 3",
    tags=["ejercicio3"],
) as dag:

    tarea_1 = BashOperator(
        task_id = "tarea_1",
        bash_command = "echo 'Ejecutar tarea 1'"
    )

    tarea_2 = BashOperator(
        task_id="tarea_2",
        bash_command="echo 'Ejecutar tarea 2'"
    )

    tarea_3 = BashOperator(
        task_id="tarea_3",
        bash_command="echo 'Ejecutar tarea 3'"
    )

    tarea_1>> tarea_2>> tarea_3

