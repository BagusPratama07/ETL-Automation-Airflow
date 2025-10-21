# ⚙️ ETL Data Pipeline Automation with Apache Airflow, PySpark, and MongoDB

This project demonstrates an **automated ETL (Extract, Transform, Load) data pipeline** built using **Apache Airflow**, **PySpark**, **MongoDB**, and **Great Expectations** for data validation.
Developed as part of the **Hacktiv8 Comprehensive Data Analytics Bootcamp (Milestone 3)**, this project simulates a real-world **Data Engineering workflow** where data flows automatically through extraction, transformation, validation, and loading stages.

---

## 🧩 Project Overview

### 🎯 Objective

The main objectives of this project are to:

- Automate a complete **ETL pipeline** using Apache Airflow DAGs.
- Perform **data validation** using _Great Expectations_ to ensure data quality.
- Execute **data cleaning and transformation** using _PySpark_.
- Load processed and validated data into a **MongoDB Atlas** NoSQL database.

This project replicates **production-grade data engineering practices** in a scalable and modular workflow environment.

---

## 🧠 Background

In today’s data-driven world, companies rely heavily on **data pipelines** to continuously extract, clean, and move data across systems efficiently.
Manual ETL processes are prone to human error, inconsistent updates, and scalability issues.

Automating ETL pipelines using **Apache Airflow** (for orchestration), **PySpark** (for distributed data processing), and **MongoDB** (as a NoSQL data store) ensures a **reliable, repeatable, and high-performance workflow** capable of handling modern data workloads.

---

## 🧮 Dataset

The dataset used in this project simulates company-level data containing both **numerical** and **categorical** variables (with at least 10 features).
It fulfills the following requirements:

- Contains both uppercase and lowercase column names.
- Includes a balanced mix of categorical and numerical fields.
- Represents a real-world business domain such as customer profiles, sales, or employee performance.

**Sample filename:**
`ev_sales_raw.csv`

---

## ⚙️ Tools & Technologies

| Category               | Tools / Libraries  |
| ---------------------- | ------------------ |
| Workflow Orchestration | Apache Airflow     |
| Data Processing        | PySpark            |
| Data Validation        | Great Expectations |
| Database               | MongoDB Atlas      |
| Programming Language   | Python             |
| Environment / IDE      | Visual Studio Code |

---

## 🔁 ETL Workflow Overview

### 📥 **1. Extract**

- Implemented in `extract_data.py`.
- Uses **PySpark** to load raw CSV data into a Spark DataFrame.
- Handles schema inference, data type consistency, and missing values.

---

### 🔧 **2. Transform**

- Implemented in `transform_data.py`.
- Performs **data cleaning, transformation, and schema standardization** using PySpark.
- The transformation process includes:

  - Removing unnecessary columns.
  - Handling missing values.
  - Renaming and normalizing column names.
  - Converting data types.
  - Standardizing categorical and numerical columns.

---

### ✅ **3. Validation (Great Expectations)**

- Validation is performed in the Jupyter Notebook: `data_validation_gx.ipynb`.
- Utilizes **Great Expectations** to perform multiple validation checks ensuring data integrity before loading.
- Validation includes:

  1. `expect_column_values_to_be_unique`
  2. `expect_column_values_to_be_between`
  3. `expect_column_values_to_be_in_set`
  4. `expect_column_values_to_be_of_type`
  5. `expect_column_values_to_not_be_null`
  6. `expect_column_mean_to_be_between`

✅ All validations returned **`success: true`**, confirming that the dataset passed all quality checks.

---

### 🗃️ **4. Load**

- Implemented in `load_to_mongo.py`.
- Loads the cleaned and validated dataset into **MongoDB Atlas** using `PyMongo`.
- The function connects to MongoDB, creates a target collection, and inserts the final dataset.

**Verification:** Data upload was confirmed via MongoDB Compass and Atlas UI.
Example:
![MongoDB Screenshot](images/mongodb_loaded_data.png)

---

## 🧭 Workflow Orchestration with Airflow

This project implements **Apache Airflow** to orchestrate and automate the ETL pipeline.

- **DAG File:** `etl_airflow_dag.py`
- **DAG Tasks:**

  1. **Extract Task** → executes `extract_data.py`
  2. **Transform Task** → executes `transform_data.py`
  3. **Load Task** → executes `load_to_mongo.py`

### ⚙️ DAG Configuration

- Defines clear task dependencies:
  **extract → transform → load**
- Each task uses a `BashOperator` to run its respective Python script.
- Error handling and logging are managed through Airflow’s Web UI for transparency and monitoring.

### ⏰ Scheduling

- The DAG runs automatically every **Saturday** at:

  - **09:10 AM**
  - **09:20 AM**
  - **09:30 AM**

- **Start Date:** November 1, 2024
- **Catchup:** Disabled (only runs the current schedule, not historical).

Graph view example:
![Airflow DAG Graph](images/airflow_dag_graph.png)

---

## 📈 Key Insights

✔️ Automated a **modular and scalable ETL pipeline** using Apache Airflow.
✔️ Ensured **data integrity and quality** through Great Expectations validation.
✔️ Performed **efficient distributed transformation** using PySpark.
✔️ Successfully loaded the transformed data into **MongoDB Atlas**.
✔️ Implemented **DAG scheduling and dependency management** with Airflow.
✔️ Built a complete **end-to-end pipeline** reflecting real-world **Data Engineering workflows**.

---

## 👤 Author

**Bagus Pratama**  
Information Technology Graduate | Data Analyst & Data Engineer  
📧 [bagusdiazp@gmail.com](mailto:bagusdiazp@gmail.com)  
🔗 [LinkedIn](https://www.linkedin.com/in/bagus-diaz-pratama)  
