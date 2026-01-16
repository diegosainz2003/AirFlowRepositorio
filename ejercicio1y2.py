
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import random


#Funcion para detectar los errores de forma intencionada
def tarea_inestable():
        if random.choice([True, False]):
                raise ValueError("Fallo simulado")
        print("Ejecucion correcta")

default_args = {
    "owner": "airflow",
    "retries": 1,
    "retry_delay": timedelta(seconds=30),
}

with DAG(
    dag_id="Ejercicio1y2",
    description="DAG para desarrollar los ejercicios 1 y 2 ",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    tags=["ejercicio","ui", "dependecias"],
) as dag:

    inicio = BashOperator(
        task_id="inicio",
        bash_command="echo 'Inicio del DAG'"
    )

    actividad_1 = BashOperator(
        task_id="actividad_1",
        bash_command="sleep 10"
    )

    actividad_2 = BashOperator(
        task_id="actividad_2",
        bash_command="sleep 10"
    )

    actividad_3 = PythonOperator(
        task_id="actividad_3",
        python_callable=tarea_inestable,
    )

    fin = BashOperator(
        task_id="fin",
        bash_command="echo 'Fin del DAG'"
    )

    # Dependencias
    inicio >> [actividad_1, actividad_2]
    [actividad_1, actividad_2] >> actividad_3
    actividad_3 >> fin