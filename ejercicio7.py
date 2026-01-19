from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.models import Variable
from airflow.hooks.base import BaseHook
from datetime import datetime

def usar_variable() :
    ruta = Variable.get("ruta_datos")
    print(f"Ruta obtenida desde la Variable: {ruta}")

def usar_conexion():
    conn = BaseHook.get_connection("conexion_demo")
    print(f"Conexion desde el Host: {conn.host}")
    print (f"Conexion desde el User: {conn.login}")

with DAG(
    dag_id="ejercicio7",
    start_date=datetime(2021, 1, 1),
    schedule_interval=None,
    catchup=False,
    description="Ejercicio 7",
    tags=["ejercicio7"],
) as dag:

    tarea_variable = PythonOperator(
        task_id="tarea_variable",
        python_callable=usar_variable,
    )

    tarea_conexion = PythonOperator(
        task_id="tarea_conexion",
        python_callable=usar_conexion,
    )

    tarea_variable >> tarea_conexion