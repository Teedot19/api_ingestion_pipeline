# API Ingestion Pipeline

A **production-ready Python ELT pipeline** for extracting, processing, and loading data from APIs into Snowflake.  
The pipeline includes features like **pagination**, **retries with exponential backoff**, **incremental loading**, **batch processing**, and **structured logging**.

---

## Features

- Reliable API extraction with **retry logic**  
- **Incremental loading** to fetch only new or updated data  
- **Pagination support** for APIs that return data in pages  
- **Batch processing** for handling large datasets efficiently  
- **Structured logging** for debugging and monitoring  
- Modular and reusable **API ingestion framework**  

---

## Tech Stack

- **Python** for scripting and data processing  
- **Requests** for HTTP API calls  
- **Logging** for observability  
- **Snowflake** as the data warehouse for storage and analytics  

---

## Installation

1. Clone the repository:

```bash
git clone <repository-url>
cd api_ingestion_pipeline

---

## 2. Create a virtual environment and activate it:

python -m venv venv
# Mac/Linux
source venv/bin/activate
# Windows
venv\Scripts\activate

---

3. Install dependencies:

pip install -r requirements.txt

---
4. Run the pipeline directly:

python api_ingestion_pipeline.py

---

from api_ingestion_pipeline import APIIngestor

ingestor = APIIngestor(base_url="https://randomuser.me")
all_users = ingestor.fetch_paginated(endpoint="/api/", per_page=100, max_pages=5)

for batch in ingestor.batch_process(all_users, batch_size=50):
    print(batch[0]["name"])
