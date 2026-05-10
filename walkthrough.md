# Big Data Engineering Project Walkthrough

This document serves as your guide to understanding the **E-Commerce Clickstream & Inventory Watch Data Pipeline** we built. You can use this explanation for your project submission or presentation.

---

## 1. What the Assignment Asked For

The assignment requested an **end-to-end Lambda or Kappa architecture data pipeline** simulating a real-world scenario (Scenario 3: E-Commerce).

It required three distinct components:
1. **Data Source:** A system that generates user clickstream events (views, cart adds, purchases) in real-time.
2. **Real-Time Stream Layer:** A system that reads the data instantly (using Kafka and Spark/Storm), calculates sliding windows (last 10 mins), and triggers a "Flash Sale" notification if a product has high interest but low conversion (> 100 views, < 5 purchases).
3. **Batch/Orchestration Layer:** A system (Airflow) that runs daily batch jobs on the accumulated data to generate analytical reports like user segmentation (Window Shoppers vs. Buyers), Top 5 viewed products, and Conversion Rates per category.

---

## 2. Our Architecture Solution

We implemented a **Lambda Architecture**. 
Lambda Architecture is designed to handle massive quantities of data by utilizing two parallel paths: a **Speed Layer** (for real-time, low-latency insights) and a **Batch Layer** (for heavy, comprehensive historical analytics).

> [!TIP]
> **Why Lambda?**
> If you only had batch processing, you wouldn't be able to trigger the "Flash Sale" immediately. If you only had stream processing, it would be very difficult and expensive to calculate massive historical reports at the end of the day. Lambda gives us the best of both worlds!

---

## 3. How the Pipeline Flows (Connecting the Files)

Here is the exact journey of a single piece of data in our system:

```mermaid
graph TD
    A[data_simulator.py] -->|1. Generates JSON Event| B(Kafka Topic: clickstream_topic)
    B -->|2. Streams continuously| C{stream_processor.py}
    
    C -->|3a. Real-Time Aggregation| D[Flash Sale Alert on Console]
    C -->|3b. Saves Raw Logs| E[(Local Data Lake: data/raw_logs)]
    
    E -.->|4. Daily Schedule Trigger| F(ecommerce_batch_dag.py in Airflow)
    
    F -->|5a. Executes Task 1| G[segment_users.py]
    F -->|5b. Executes Task 2| H[conversion_analytics.py]
    
    G --> I[data/reports/user_segmentation.csv & top_5_products.txt]
    H --> J[data/reports/category_conversion_rates.csv]
```

1. **Generation:** `data_simulator.py` creates a fake user click and pushes it into **Kafka**.
2. **Speed Layer:** `stream_processor.py` constantly listens to Kafka. It tracks a 10-minute sliding window of the data in RAM to check if a product needs a "Flash Sale". Simultaneously, it dumps a copy of the raw data into `data/raw_logs/`.
3. **Orchestration:** **Apache Airflow** waits. Once a day (or manually triggered by you), it kicks off a workflow defined in `ecommerce_batch_dag.py`.
4. **Batch Layer:** The DAG runs `segment_users.py` and `conversion_analytics.py`. These scripts grab ALL the data sitting in `data/raw_logs/`, do heavy calculations, and spit out the final business reports.

---

## 4. File-By-File Breakdown

### `docker-compose.yml`
**What it does:** Sets up your heavy infrastructure using containers.
**Explanation:** It spins up Zookeeper (manager for Kafka), Kafka (the message broker that acts as a giant buffer queue for the data), and Apache Airflow (the orchestrator/scheduler). This isolates the messy software installations from your computer.

### `src/data_simulator.py`
**What it does:** Acts as the data producer.
**Explanation:** It uses Python's `random` and `time` libraries to generate JSON events containing a `user_id`, `product_id`, `category`, `event_type`, and `timestamp`. It simulates real life by making "views" happen 85% of the time, and "purchases" only 5% of the time. It sends these over port `9092` to our Kafka container.

### `src/stream_processor.py`
**What it does:** Acts as the Real-Time Speed Layer.
**Explanation:** Written in PySpark (Spark Structured Streaming). It connects to Kafka and reads the events as an infinite table. 
- It sets a "watermark" to handle late-arriving data.
- It groups the data by `product_id` over a sliding window (10 minutes long, moving forward every 1 minute).
- If it sees a product hitting the threshold, it pushes an alert to the console.
- **Crucially:** It uses `writeStream` to dump the raw events as `.json` files into the `raw_logs` folder, feeding the batch layer.

### `dags/ecommerce_batch_dag.py`
**What it does:** Acts as the traffic cop (Orchestrator).
**Explanation:** This is an Airflow DAG (Directed Acyclic Graph). It tells Airflow: "Run `segment_users.py` first. When that succeeds, run `conversion_analytics.py`." It schedules this to happen once a day.

### `scripts/segment_users.py`
**What it does:** Generates business intelligence.
**Explanation:** It reads all the scattered JSON files from the data lake (`raw_logs`), merges them using Pandas, and loops through the unique users. If a user ever had an `event_type == 'purchase'`, they are a "Buyer". Otherwise, they are a "Window Shopper". It also counts the top 5 most viewed products.

### `scripts/conversion_analytics.py`
**What it does:** Calculates the final conversion metrics.
**Explanation:** It reads the data, groups it by product category, and divides the total number of purchases by the total number of views. It outputs a percentage metric that tells the business which product categories are successfully turning views into sales.
