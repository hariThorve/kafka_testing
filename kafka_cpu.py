import base64
import io
import json
import os
import sys
import time
import uuid
from confluent_kafka import Consumer, Producer
from PIL import Image

BOOTSTRAP = "localhost:9092"
JOBS_TOPIC = "ollama_jobs"
RESULTS_TOPIC = "ollama_results"
IMAGE_PATH = "invoice.webp"


def load_image_base64(image_path):
    img = Image.open(image_path).convert("RGB")
    img.thumbnail((1600, 1600))
    buffer = io.BytesIO()
    img.save(buffer, format="JPEG", quality=85)
    return base64.b64encode(buffer.getvalue()).decode()


def send_ollama_job(image_path):
    job_id = str(uuid.uuid4())
    job = {
        "job_id": job_id,
        "prompt": "Extract all key-value pairs from this document as JSON.",
        "images": [load_image_base64(image_path)],
    }
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    producer.produce(JOBS_TOPIC, key=job_id, value=json.dumps(job))
    producer.flush()
    return job_id


def wait_for_result(job_id, timeout=600):
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": f"cpu-{job_id}",
        "auto.offset.reset": "earliest",
    })
    consumer.subscribe([RESULTS_TOPIC])
    start = time.time()
    try:
        while time.time() - start < timeout:
            msg = consumer.poll(1.0)
            if msg is None or msg.error():
                continue
            result = json.loads(msg.value())
            if result["job_id"] == job_id:
                return result
    finally:
        consumer.close()
    return None


def addition(a, b):
    return a + b


def subtraction(a, b):
    return a - b


def multiplication(a, b):
    return a * b


def reverse_text(text):
    return text[::-1]


def main():
    image_path = sys.argv[1] if len(sys.argv) > 1 else IMAGE_PATH
    if not os.path.exists(image_path):
        raise FileNotFoundError(f"Image not found: {image_path[:100]}")

    print("############ STEP 1 #########")
    print("Sending Ollama job to Kafka")
    job_id = send_ollama_job(image_path)
    print("Job sent:", job_id)

    print("############ STEP 2 #########")
    print("Addition")
    print("Result:", addition(10, 5))

    print("############ STEP 3 #########")
    print("Subtraction")
    print("Result:", subtraction(10, 5))

    print("############ STEP 4 #########")
    print("Multiplication")
    print("Result:", multiplication(10, 5))

    print("############ STEP 5 #########")
    print("Reverse text")
    print("Result:", reverse_text("pipeline"))

    print("############ STEP 6 #########")
    print("Waiting for Ollama result")
    result = wait_for_result(job_id)

    if result is None:
        print("Timed out waiting for Ollama")
    elif "error" in result:
        print("Ollama failed:", result["error"])
    else:
        print("Ollama output:", result["response"])

    print("Pipeline finished")


if __name__ == "__main__":
    main()