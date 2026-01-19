from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.python import get_current_context
from datetime import datetime

def desarrollar_ruta () :
    ruta = "/Users/diego.sainz/Desktop/airflow-local/data"
    return ruta

def devolver_ruta():
    context = get_current_context()
    ti = context["ti"]
    ruta_recibida = ti.xcom_pull(task_ids="desarrollar_ruta")
    print(f"La ruta recibida es: {ruta_recibida}")

with DAG(
    dag_id="ejercicio5",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    description="Ejercicio 5",
    tags=["ejercicio5"],
) as dag:

    tarea_generar = PythonOperator(
        task_id="desarrollar_ruta",
        python_callable=desarrollar_ruta,
    )

    tarea_leer = PythonOperator(
        task_id="devolver_ruta",
        python_callable=devolver_ruta,
    )

    tarea_generar >> tarea_leer