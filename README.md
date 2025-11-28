# ☁️ Orchestrated ETL Pipeline Using Google Cloud Composer (Airflow)

This project demonstrates an end-to-end **orchestrated ETL pipeline** built using **Google Cloud Composer (Apache Airflow)**.  
The pipeline automates the process of moving data from **Google Cloud Storage (GCS)** to **BigQuery**, creating datasets, tables, loading data, and writing audit logs.

---

## 🚀 Technologies Used
- Apache Airflow (Cloud Composer)
- Google Cloud Storage (GCS)
- Google BigQuery
- Bash Operators
- BigQuery Operators
- Python

---

## 🏗️ Architecture Diagram

![Architecture](architecture/architecture.png)

---

## 📂 Folder Structure

cloud-composer-etl-pipeline/
│── dags/
│ └── end_to_end_pipeline.py
│── data/
│ └── customer_details.csv
│── architecture/
│ └── architecture.png
│── bigquery/
│ └── (optional schema or SQL files)
│── README.md
│── .gitignore


---

## 🔄 Pipeline Workflow

1. **Start the DAG**
2. **Create GCS Bucket**
3. **Copy raw CSV file into the bucket**
4. **Create BigQuery dataset**
5. **Create BigQuery tables**
6. **Load data from GCS into BigQuery**
7. **Insert audit log into audit table**
8. **End the pipeline**

---

## ▶️ How to Deploy in Cloud Composer

1. Open Cloud Composer → Environment
2. Click **Airflow Web UI**
3. Navigate to:
/home/airflow/gcs/dags/
4. Upload:
- `end_to_end_pipeline.py`
5. Enable the DAG
6. Trigger manually

---

## 📊 BigQuery Tables Created
- `customer_details`
- `customer_audit`

---

## ⭐ Features
✔ Fully automated ETL using Airflow  
✔ Uses BigQuery operators (dataset, table creation, load job)  
✔ GCS-to-BigQuery data pipeline  
✔ Audit logging to track pipeline success  
✔ Follows production-style DAG structure  
✔ Clean, professional GitHub documentation  

---

## 👤 Author
**Crescens Penumala**  
LinkedIn: https://www.linkedin.com/in/crescens-penumala/
