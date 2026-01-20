from airflow import DAG
from airflow.sensors.filesystem import FileSensor
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
from datetime import datetime, timedelta
import os

os.environ["AIRFLOW_CONN_FS_DEFAULT"] = "fs:///"

default_args = {
    "owner": "airflow",
    "retries": 3,
    "retry_delay": timedelta(seconds=30),
}

def ingestar_datos():
    print("Ingestando los datos desde el fichero origen")

def transformar_datos():
    print("Transformando datos de los ficheros")

def carga_datos():
    print("Cargando datos en los ficheros de destino")

with DAG(
    dag_id="ejercicio10",
    start_date=datetime(2024, 1, 1),
    schedule_interval=None,
    catchup=False,
    default_args=default_args,
    description="Ejercicio 10",
    tags=["ejercicio10", "etl", "buenas_practicas"],
) as dag:

    esperar_ventas = FileSensor(
        task_id="esperar_datos_ventas",
        filepath="/opt/airflow/data/origen_ventas.txt",
        fs_conn_id="fs_default",
        poke_interval=10,
        timeout=200,
        mode='reschedule',
    )

    esperar_clientes = FileSensor(
        task_id="esperar_datos_clientes",
        filepath="/opt/airflow/data/origen_clientes.txt",
        fs_conn_id="fs_default",
        poke_interval=10,
        timeout=200,
        mode='reschedule',
    )

    ingesta=PythonOperator(
    task_id="ingestar",
    python_callable=ingestar_datos,
    )

    transforma=PythonOperator(
        task_id="transformar",
        python_callable=transformar_datos,
    )

    carga=PythonOperator(
        task_id="cargar",
        python_callable=carga_datos,
    )

    fin=BashOperator(
        task_id="fin",
        bash_command="echo 'ETL finalizado correctamente'",
    )

    [esperar_ventas, esperar_clientes] >> ingesta
    ingesta >> transforma >> carga >> fin