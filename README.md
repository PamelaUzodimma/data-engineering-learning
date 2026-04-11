# Customer Churn Prediction Pipeline

An end-to-end data pipeline built with **Apache Airflow** that predicts customer churn for a telecom company.

## Pipeline Steps
1. Fetch complaint data from API
2. Fetch customer profile data from API
3. Clean complaint data
4. Clean customer data
5. Join both datasets on customer_id
6. Train a Random Forest churn prediction model
7. Deploy the trained model

## Tech Stack
- Apache Airflow
- Python
- scikit-learn
- REST APIs

## How to Run
1. Place `churn_pipeline.py` in your Airflow `dags/` folder
2. Trigger the DAG manually from the Airflow UI
