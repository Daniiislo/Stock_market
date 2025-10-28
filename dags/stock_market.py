from airflow.decorators import dag, task
from airflow.hooks.base import BaseHook
from airflow.sensors.base import PokeReturnValue
from airflow.operators.python import PythonOperator
from airflow.providers.docker.operators.docker import DockerOperator
from datetime import datetime
from airflow.models import Variable
from airflow.utils.dates import days_ago

from include.stock_market.task import (
    _get_stock_prices,
    _load_csv_to_postgres,
    _store_prices,
    _get_formatted_csv,
)

from astro import sql as aql
from astro.sql.table import Table, Metadata
from astro.files import File

from include.stock_market.task import BUCKET_NAME


SYMBOL = Variable.get("stock_symbol", default_var="NVDA")


@dag(
    start_date=days_ago(1),
    schedule="@daily",
    catchup=False,
    tags=["stock_market"],
)
def stock_market():

    @task.sensor(poke_interval=30, timeout=300, mode="poke")
    def is_api_available():
        import requests

        api = BaseHook.get_connection("stock_api")
        url = f"{api.host}{api.extra_dejson['endpoint']}"
        print(f"Checking API availability at: {url}")

        response = requests.get(url, headers=api.extra_dejson["headers"])
        condition = response.json()["finance"]["result"] is None

        return PokeReturnValue(is_done=condition, xcom_value=url)

    get_stock_prices = PythonOperator(
        task_id="get_stock_prices",
        python_callable=_get_stock_prices,
        op_kwargs={
            "url": '{{ti.xcom_pull(task_ids="is_api_available")}}',
            "symbol": SYMBOL,
        },
    )

    store_prices = PythonOperator(
        task_id="store_prices",
        python_callable=_store_prices,
        op_kwargs={
            "stock": '{{ti.xcom_pull(task_ids="get_stock_prices")}}',
            "ds_nodash": "{{ ds_nodash }}",
        },
    )

    format_prices = DockerOperator(
        task_id="format_prices",
        image="airflow/stock-app",
        api_version="auto",
        auto_remove="force",
        docker_url="tcp://docker-proxy:2375",
        network_mode="container:spark-master",
        tty=True,
        xcom_all=False,
        mount_tmp_dir=False,
        environment={
            "SPARK_APPLICATION_ARGS": '{{ti.xcom_pull(task_ids="store_prices")}}',
        },
    )

    get_formatted_csv = PythonOperator(
        task_id="get_formatted_csv",
        python_callable=_get_formatted_csv,
        op_kwargs={
            "path": '{{ti.xcom_pull(task_ids="store_prices")}}/formatted_prices.csv',
            "ds_nodash": "{{ ds_nodash }}",
        },
    )

    load_to_dw = PythonOperator(
        task_id="load_to_dw",
        python_callable=_load_csv_to_postgres,
        provide_context=True,
        op_kwargs={
            "symbol": SYMBOL,
        },
    )

    (
        is_api_available()
        >> get_stock_prices
        >> store_prices
        >> format_prices
        >> get_formatted_csv
        >> load_to_dw
    )


stock_market()
