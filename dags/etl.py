from airflow import DAG
from airflow.providers.http.operators.http import HttpOperator
from airflow.decorators import task
from airflow.providers.postgres.hooks.postgres import PostgresHook
from pendulum import datetime  
import json                  
import os

with DAG(
    dag_id='nasa_etl',
    start_date=datetime(2023, 1, 1),  
    schedule='@daily',
    catchup=False
) as dag:

   
    @task
    def create_table():
        postgres_hook = PostgresHook(postgres_conn_id='postgres_connection')
        create_table_query = """
        DO $$ 
        BEGIN
            IF NOT EXISTS (
                SELECT FROM information_schema.tables 
                WHERE table_name = 'apod_data'
            ) THEN
                CREATE TABLE apod_data (
                    id SERIAL PRIMARY KEY,
                    title VARCHAR(255),
                    explanation TEXT,
                    url TEXT,
                    date DATE,
                    media_type VARCHAR(50)
                );
            END IF;
        END $$;
        """
        postgres_hook.run(create_table_query)

    extract_apod = HttpOperator(
        task_id='extract_apod',
        method='GET',
        http_conn_id='nasa_api',
        endpoint='/planetary/apod',
        data={"api_key": "{{conn.nasa_api.extra_dejson.api_key}}"},
        response_filter=lambda response: response.json(),
        log_response=True
    )

    @task
    def transform_apod_data(response):
        apod_data = {
            'title': response.get('title', ''),  #  fixed
            'explanation': response.get('explanation', ''),
            'url': response.get('url', ''),
            'date': response.get('date', ''),
            'media_type': response.get('media_type', '')
        }
        return apod_data

    @task
    def load_apod_data(apod_data):
        postgres_hook = PostgresHook(postgres_conn_id='postgres_connection')
        insert_query = """
        INSERT INTO apod_data (title, explanation, url, date, media_type)
        VALUES (%s, %s, %s, %s, %s);
        """
        postgres_hook.run(insert_query, parameters=(
            apod_data['title'],
            apod_data['explanation'],
            apod_data['url'],
            apod_data['date'],
            apod_data['media_type']
        ))

    # Task dependencies inside DAG block
    create_table() >> extract_apod
    api_response = extract_apod.output
    transformed_data = transform_apod_data(api_response)
    load_apod_data(transformed_data)  # 