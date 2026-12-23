import json
import os
import sqlite3
import threading
import time
import uuid

import requests
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from confluent_kafka.admin import AdminClient, NewTopic

BROKER = os.getenv("KAFKA_BROKER", "localhost:9092")
GPU_URL = os.getenv("GPU_URL", "http://localhost:5005")

INVOICE_TEXT = "City Hospital. Patient: A. Kumar. Room rent 8000, Pharmacy 4500, Lab 2200. Total 14700."
DISCHARGE_TEXT = "Admitted with high fever for 3 days. Diagnosed with dengue. IV fluids given. Discharged stable."
CLAIM_TEXT = ("Dengue claim, 3 day stay. Room rent 8000 per day, ICU 2 days 30000, CT brain 9000, "
              "MRI spine 12000, platelet tests 14 times 4200, antibiotics 18000, total billed 97200.")

TASKS = {
    "invoice_extraction": f"Return only JSON with patient_name and total_amount from this invoice: {INVOICE_TEXT}",
    "discharge_summary": f"Summarise this discharge note in 2 lines: {DISCHARGE_TEXT}",
    "fraud_audit": ("Act as a health insurance auditor. Check every bill item for medical necessity, "
                    "pricing and arithmetic errors, explain each in detail, then give a fraud risk "
                    f"score out of 100 with reasons. Claim: {CLAIM_TEXT}"),
}


"""
Prints the ############ STEP N ######### banner with the current time.
It makes the order of pipeline events easy to follow.
"""

def log(step, text):
    print(f"############ STEP {step} ######### [{time.strftime('%X')}] {text}")

"""
Creates the llm_requests and llm_results Kafka topics.
If they already exist, it carries on.
"""
def create_topics():
    admin = AdminClient({"bootstrap.servers": BROKER})
    topics = [NewTopic(name, num_partitions=1, replication_factor=1)
              for name in ["llm_requests", "llm_results"]]
    for future in admin.create_topics(topics).values():
        try:
            future.result()
        except KafkaException as e:
            if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                raise

"""
Publishes all 3 LLM tasks to llm_requests under one job ID.
It doesn't wait for the model to answer.
"""
def publish_jobs(job_id):
    producer = Producer({"bootstrap.servers": BROKER})
    for step, (task, prompt) in enumerate(TASKS.items(), start=1):
        job = {"job_id": job_id, "task": task, "prompt": prompt}
        producer.produce("llm_requests", json.dumps(job).encode())
        log(step, f"published {task}")
    producer.flush()


"""
Runs in a background thread, reading jobs from Kafka and submitting them to the GPU API.
It polls for each result and publishes it to llm_results.
"""
def gpu_worker(job_id):
    consumer = Consumer({"bootstrap.servers": BROKER,
                         "group.id": f"worker-{job_id}",
                         "auto.offset.reset": "earliest"})
    consumer.subscribe(["llm_requests"])
    producer = Producer({"bootstrap.servers": BROKER})
    pending = {}
    finished = 0

    def publish(task, result):
        data = {"job_id": job_id, "task": task, **result}
        producer.produce("llm_results", json.dumps(data).encode())
        producer.flush()

    deadline = time.time() + 1200
    while finished < len(TASKS) and time.time() < deadline:
        message = consumer.poll(1.0)
        if message is not None and not message.error():
            job = json.loads(message.value())
            if job["job_id"] == job_id:
                try:
                    response = requests.post(f"{GPU_URL}/submit", json=job, timeout=30)
                    response.raise_for_status()
                    pending[job["task"]] = response.json()["task_id"]
                except Exception as e:
                    publish(job["task"], {"status": "error", "output": str(e), "seconds": 0})
                    finished += 1

        for task, task_id in list(pending.items()):
            try:
                result = requests.get(f"{GPU_URL}/result/{task_id}", timeout=30).json()
            except Exception as e:
                print(f"Polling failed for {task}: {e}")
                continue
            if result["status"] != "pending":
                publish(task, result)
                del pending[task]
                finished += 1
    consumer.close()

"""
Simulates a policy check, a notification and a report, each taking 2 seconds.
They run without waiting for the LLM, which shows the async behaviour.
"""
def unrelated_tasks():
    for name in ["policy check", "send notification", "generate report"]:
        time.sleep(2)
        log(3, f"unrelated task done: {name}")


"""
Reads llm_results until all this job's results arrive or the timeout passes.
It returns them keyed by task name.
"""
def collect_results(job_id, timeout=1200):
    consumer = Consumer({"bootstrap.servers": BROKER,
                         "group.id": f"cpu-{job_id}",
                         "auto.offset.reset": "earliest"})
    consumer.subscribe(["llm_results"])
    results = {}
    deadline = time.time() + timeout
    while len(results) < len(TASKS) and time.time() < deadline:
        message = consumer.poll(1.0)
        if message is None:
            continue
        if message.error():
            print(f"Kafka error: {message.error()}")
            continue
        data = json.loads(message.value())
        if data["job_id"] == job_id:
            results[data["task"]] = data
            log(4, f"received {data['task']} ({data['status']}, {data['seconds']}s)")
    consumer.close()
    return results

"""
Saves each result to the llm_output table in SQLite (pipeline.db).
This step depends on the LLM output.
"""
def save_to_db(results):
    connection = sqlite3.connect("pipeline.db")
    with connection:
        connection.execute("""CREATE TABLE IF NOT EXISTS llm_output (
            job_id TEXT, task TEXT, status TEXT, output TEXT, seconds REAL,
            PRIMARY KEY (job_id, task))""")
        for r in results.values():
            connection.execute("INSERT OR REPLACE INTO llm_output VALUES (?, ?, ?, ?, ?)",
                               (r["job_id"], r["task"], r["status"], r["output"], r["seconds"]))
            log(5, f"saved {r['task']}: {r['output']}")
    connection.close()

"""
Creates the topics, publishes the jobs and starts the worker thread.
It then runs the unrelated tasks, collects the results and saves them.
"""
def main():
    start = time.time()
    job_id = str(uuid.uuid4())
    create_topics()
    publish_jobs(job_id)
    threading.Thread(target=gpu_worker, args=(job_id,), daemon=True).start()
    unrelated_tasks()
    results = collect_results(job_id)
    save_to_db(results)
    missing = set(TASKS) - set(results)
    if missing:
        log(6, f"timed out waiting for: {missing}")
    log(6, f"pipeline finished in {round(time.time() - start, 1)}s")


if __name__ == "__main__":
    main()