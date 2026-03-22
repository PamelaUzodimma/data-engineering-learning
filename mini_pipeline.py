from airflow import DAG
from airflow.operators.python import PythonOperator
from datetime import datetime

def generate_data(**context):
    numbers = list(range(1, 11))
    print(f"Generated numbers: {numbers}")
    context['ti'].xcom_push(key='numbers', value=numbers)

def process_data(**context):
    numbers = context['ti'].xcom_pull(key='numbers', task_ids='generate_data')
    squared = [n ** 2 for n in numbers]
    print(f"Squared numbers: {squared}")
    context['ti'].xcom_push(key='squared', value=squared)

def save_data(**context):
    squared = context['ti'].xcom_pull(key='squared', task_ids='process_data')
    filepath = '/tmp/processed_data.txt'
    with open(filepath, 'w') as f:
        for num in squared:
            f.write(f"{num}\n")
    print(f"Data saved to {filepath}")

def notify_completion():
    print("Pipeline completed successfully! All tasks finished.")

with DAG(
    dag_id='mini_data_pipeline',
    start_date=datetime(2025, 1, 1),
    schedule=None,
    catchup=False,
    tags=['learning', 'mini-project'],
) as dag:

    t1 = PythonOperator(task_id='generate_data',     python_callable=generate_data)
    t2 = PythonOperator(task_id='process_data',      python_callable=process_data)
    t3 = PythonOperator(task_id='save_data',         python_callable=save_data)
    t4 = PythonOperator(task_id='notify_completion', python_callable=notify_completion)

    t1 >> t2 >> t3 >> t4
