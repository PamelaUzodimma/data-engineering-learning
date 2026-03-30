import json
import os
import requests

from airflow.sdk import DAG
from pendulum import datetime
from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator

LAUNCHES_FILE = "/home/pamela/airflow/airflow-venv/dags/commit-or-bounce/launches.json"
IMAGES_DIR = "/home/pamela/airflow/airflow-venv/dags/commit-or-bounce/images"
API_URL = "https://ll.thespacedevs.com/2.3.0/launches/"

with DAG(
    dag_id="commit_rocket",
    start_date=datetime(2026, 3, 24),
    schedule=None,
):
    download_launches = BashOperator(
        task_id="download_launches",
        bash_command=(
            f"mkdir -p {IMAGES_DIR} && "
            f"curl -o {LAUNCHES_FILE} -L '{API_URL}'"
        ),
    )

    def get_rockets():
        with open(LAUNCHES_FILE) as file:
            launches = json.load(file)

        image_urls = []
        for launch in launches["results"]:
            if launch.get("image"):
                image_urls.append(launch["image"])
        print(f"Found {len(image_urls)} image URLs")

        for image_url in image_urls:
            try:
                response = requests.get(image_url, timeout=10)
                response.raise_for_status()
                image_filename = image_url.split("/")[-1]
                target_file = f"{IMAGES_DIR}/{image_filename}"
                if not os.path.exists(target_file):
                    with open(target_file, "wb") as f:
                        f.write(response.content)
                    print(f"Downloaded: {image_filename}")
                else:
                    print(f"Already exists, skipping: {image_filename}")
            except Exception as e:
                print(f"Failed to download {image_url}: {e}")

    get_image = PythonOperator(
        task_id="get_image",
        python_callable=get_rockets,
    )

    count_image = BashOperator(
        task_id="count_image",
        bash_command=f"echo 'There are now $(ls {IMAGES_DIR} | wc -l) rocket images downloaded.'",
    )

    download_launches >> get_image >> count_image