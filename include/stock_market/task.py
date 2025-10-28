from airflow.hooks.base import BaseHook
from minio import Minio
import json
from io import BytesIO, StringIO
import requests
from airflow.exceptions import AirflowNotFoundException
from sqlalchemy import create_engine
import pandas as pd

BUCKET_NAME = 'stock-market'

def _get_minio_client():
    minio = BaseHook.get_connection('minio')

    client = Minio(
        endpoint=minio.extra_dejson['endpoint_url'].split('//')[1],
        access_key=minio.login,
        secret_key=minio.password,
        secure=False,
    )

    return client

def _get_stock_prices(url, symbol):
    url = f"{url}{symbol}?metrics=high?&interval=1d&range=1y"

    api = BaseHook.get_connection('stock_api')

    response = requests.get(url, headers=api.extra_dejson['headers'])

    return json.dumps(response.json()['chart']['result'][0])

def _store_prices(stock, ds_nodash):
    client = _get_minio_client()
    if not client.bucket_exists(BUCKET_NAME):
        client.make_bucket(BUCKET_NAME)

    stock = json.loads(stock)
    symbol = stock['meta']['symbol']
    data = json.dumps(stock, ensure_ascii=False).encode('utf-8')

    object_name = f"{symbol}/{ds_nodash}/prices.json"
    obj = client.put_object(
        bucket_name=BUCKET_NAME,
        object_name=object_name,
        data=BytesIO(data),
        length=len(data),
    )

    return f'{obj.bucket_name}/{symbol}/{ds_nodash}'

def _get_formatted_csv(path, ds_nodash):
    client = _get_minio_client()
    prefix_name = f"{path.split('/')[1]}/{ds_nodash}/formatted_prices/"
    objects = client.list_objects(BUCKET_NAME, prefix=prefix_name, recursive=True)

    for obj in objects:
        if obj.object_name.endswith('.csv'):
            return obj.object_name
    
    print(prefix_name)
    raise AirflowNotFoundException(f"The csv file does not exist!")

def _load_csv_to_postgres(symbol, **context):
    csv_path = context['ti'].xcom_pull(task_ids='get_formatted_csv')
    print(f"📂 Loading file: {csv_path}")
    
    client = _get_minio_client()
    
    try:
        response = client.get_object(BUCKET_NAME, csv_path)
        df = pd.read_csv(StringIO(response.read().decode('utf-8')))

        # Rename columns to match PostgreSQL table schema
        df = df.rename(columns={"open": "open_price"})
        df['symbol'] = symbol

        print(f"Read {len(df)} rows from CSV")
        print(f"Columns: {df.columns.tolist()}")
    except Exception as e:
        raise AirflowNotFoundException(f"Failed to read CSV from MinIO: {e}")
    finally:
        response.close()
        response.release_conn()
    
    postgres_conn = BaseHook.get_connection("postgres")
    engine = create_engine(
        f"postgresql://{postgres_conn.login}:{postgres_conn.password}"
        f"@{postgres_conn.host}:{postgres_conn.port}/{postgres_conn.schema}"
    )
    
    try:
        df.to_sql(
            name='stock_market',
            schema='stock_data',
            con=engine,
            if_exists='append',
            index=False,
            method='multi',
            chunksize=1000
        )
        print(f"Successfully loaded {len(df)} rows to stock_data.stock_market")
    except Exception as e:
        print(f"Failed to load data to PostgreSQL: {e}")
        raise
    finally:
        engine.dispose()



    