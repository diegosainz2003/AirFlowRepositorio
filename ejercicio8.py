from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime, timedelta

def tarea_error():
    print("Esta tarea falla")
    raise ValueError("Error provocado para probrar retry")

def tarea_correcta():
    print("Esta tarea se ejecuta correctamente si la anterior se realiza")

default_args = {
    'retries': 3,
    'retry_delay': timedelta(seconds=30),
}

with DAG(
    dag_id='ejercicio8',
    default_args=default_args,
    start_date=datetime(2021, 1, 1),
    schedule_interval=None,
    catchup=False,
    description='Ejercicio 8',
    tags=['ejercicio8'],
) as dag:

    fallar = PythonOperator(
        task_id='tarea_que_falla',
        python_callable=tarea_error,
    )

    seguir = PythonOperator(
        task_id='tarea_que_sigue',
        python_callable=tarea_correcta,
    )

    fallar >> seguir