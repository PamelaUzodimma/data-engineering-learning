from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from datetime import datetime
import requests
import json
import os

DATA_DIR = os.path.expanduser("~/airflow/dags/data")
os.makedirs(DATA_DIR, exist_ok=True)

def _get_complaint_data():
    print("Fetching complaint data from API...")
    response = requests.get("https://jsonplaceholder.typicode.com/posts")
    raw_data = response.json()
    complaints = raw_data[:100]
    formatted = []
    for item in complaints:
        formatted.append({
            "complaint_id": item["id"],
            "customer_id": item["userId"],
            "description": item["body"],
            "title": item["title"]
        })
    save_path = os.path.join(DATA_DIR, "raw_complaints.json")
    with open(save_path, "w") as f:
        json.dump(formatted, f)
    print(f"Saved {len(formatted)} complaints to {save_path}")

def _get_customer_data():
    print("Fetching customer data from API...")
    response = requests.get("https://jsonplaceholder.typicode.com/users")
    raw_data = response.json()
    formatted = []
    for item in raw_data:
        formatted.append({
            "customer_id": item["id"],
            "name": item["name"],
            "email": item["email"],
            "city": item["address"]["city"],
            "company": item["company"]["name"]
        })
    save_path = os.path.join(DATA_DIR, "raw_customers.json")
    with open(save_path, "w") as f:
        json.dump(formatted, f)
    print(f"Saved {len(formatted)} customers to {save_path}")

def _clean_complaint_data():
    print("Cleaning complaint data...")
    load_path = os.path.join(DATA_DIR, "raw_complaints.json")
    with open(load_path, "r") as f:
        complaints = json.load(f)
    cleaned = [item for item in complaints if item.get("customer_id") and item.get("description")]
    save_path = os.path.join(DATA_DIR, "clean_complaints.json")
    with open(save_path, "w") as f:
        json.dump(cleaned, f)
    print(f"Cleaned complaints: {len(cleaned)} records saved")

def _clean_customer_data():
    print("Cleaning customer data...")
    load_path = os.path.join(DATA_DIR, "raw_customers.json")
    with open(load_path, "r") as f:
        customers = json.load(f)
    cleaned = [item for item in customers if item.get("customer_id") and item.get("email")]
    save_path = os.path.join(DATA_DIR, "clean_customers.json")
    with open(save_path, "w") as f:
        json.dump(cleaned, f)
    print(f"Cleaned customers: {len(cleaned)} records saved")

def _join_datasets():
    print("Joining datasets...")
    with open(os.path.join(DATA_DIR, "clean_complaints.json"), "r") as f:
        complaints = json.load(f)
    with open(os.path.join(DATA_DIR, "clean_customers.json"), "r") as f:
        customers = json.load(f)
    customer_map = {c["customer_id"]: c for c in customers}
    joined = []
    for complaint in complaints:
        cid = complaint["customer_id"]
        if cid in customer_map:
            merged = {}
            merged.update(customer_map[cid])
            merged.update(complaint)
            joined.append(merged)
    save_path = os.path.join(DATA_DIR, "joined_data.json")
    with open(save_path, "w") as f:
        json.dump(joined, f)
    print(f"Joined dataset: {len(joined)} records saved")

def _train_ml():
    print("Training churn prediction model...")
    from sklearn.ensemble import RandomForestClassifier
    from sklearn.model_selection import train_test_split
    import joblib
    with open(os.path.join(DATA_DIR, "joined_data.json"), "r") as f:
        data = json.load(f)
    complaint_count = {}
    for record in data:
        cid = record["customer_id"]
        complaint_count[cid] = complaint_count.get(cid, 0) + 1
    X = []
    y = []
    seen = set()
    for record in data:
        cid = record["customer_id"]
        if cid not in seen:
            seen.add(cid)
            count = complaint_count[cid]
            X.append([count, cid])
            y.append(1 if count > 5 else 0)
    X_train, X_test, y_train, y_test = train_test_split(X, y, test_size=0.2, random_state=42)
    model = RandomForestClassifier(n_estimators=10, random_state=42)
    model.fit(X_train, y_train)
    accuracy = model.score(X_test, y_test)
    print(f"Model accuracy: {accuracy * 100:.1f}%")
    model_path = os.path.join(DATA_DIR, "churn_model.pkl")
    joblib.dump(model, model_path)
    print(f"Model saved to {model_path}")

def _deploy_ml():
    print("Deploying model...")
    model_path = os.path.join(DATA_DIR, "churn_model.pkl")
    if os.path.exists(model_path):
        size_kb = os.path.getsize(model_path) / 1024
        print(f"Model is ready at: {model_path}")
        print(f"Model file size: {size_kb:.1f} KB")
        print("Deployment complete!")
    else:
        raise FileNotFoundError("Model file not found! Training may have failed.")

with DAG(
    dag_id="churn_pipeline",
    start_date=datetime(2026, 4, 7),
    schedule=None,
    catchup=False
):
    start = EmptyOperator(task_id="start")

    get_complaint_data = PythonOperator(
        task_id="get_complaint_data",
        python_callable=_get_complaint_data
    )
    get_customer_data = PythonOperator(
        task_id="get_customer_data",
        python_callable=_get_customer_data
    )
    clean_complaint_data = PythonOperator(
        task_id="clean_complaint_data",
        python_callable=_clean_complaint_data
    )
    clean_customer_data = PythonOperator(
        task_id="clean_customer_data",
        python_callable=_clean_customer_data
    )
    join_datasets = PythonOperator(
        task_id="join_datasets",
        python_callable=_join_datasets
    )
    train_ml = PythonOperator(
        task_id="train_ml",
        python_callable=_train_ml
    )
    deploy_ml = PythonOperator(
        task_id="deploy_ml",
        python_callable=_deploy_ml
    )

    start >> [get_complaint_data, get_customer_data]
    get_complaint_data >> clean_complaint_data
    get_customer_data >> clean_customer_data
    [clean_complaint_data, clean_customer_data] >> join_datasets
    join_datasets >> train_ml >> deploy_ml
