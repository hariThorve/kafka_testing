import json
import threading
import requests
from confluent_kafka import Consumer, Producer
from flask import Flask, request, jsonify

app = Flask(__name__)

BOOTSTRAP = "localhost:9092"
JOBS_TOPIC = "ollama_jobs"
RESULTS_TOPIC = "ollama_results"
OLLAMA_URL = "http://localhost:11434/api/chat"
MODEL = "gemma4:e4b"


def call_ollama(prompt, images=None):
    message = {"role": "user", "content": prompt}
    if images:
        message["images"] = images

    payload = {
        "model": MODEL,
        "messages": [message],
        "stream": False,
        "options": {"temperature": 0},
    }
    resp = requests.post(OLLAMA_URL, json=payload, timeout=300)
    if resp.status_code != 200:
        raise Exception(resp.text)
    return resp.json()["message"]["content"]


@app.route("/chat", methods=["POST"])
def chat():
    print("############ API STEP 1 #########")
    print("Request accepted")
    body = request.get_json()

    print("############ API STEP 2 #########")
    print("Working on it")
    try:
        response = call_ollama(body["prompt"], body.get("images"))
    except Exception as e:
        print("Ollama failed:", e)
        return jsonify({"error": str(e)}), 500

    print("############ API STEP 3 #########")
    print("Done, sending response")
    return jsonify({"response": response})


def kafka_worker():
    consumer = Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": "gpu-worker",
        "auto.offset.reset": "earliest",
        "max.poll.interval.ms": 600000,
    })
    producer = Producer({"bootstrap.servers": BOOTSTRAP})
    consumer.subscribe([JOBS_TOPIC])

    print("############ KAFKA STEP 1 #########")
    print("Kafka worker started, waiting for jobs")

    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            print("Kafka error:", msg.error())
            continue

        job = json.loads(msg.value())

        print("############ KAFKA STEP 2 #########")
        print("Job accepted:", job["job_id"])

        print("############ KAFKA STEP 3 #########")
        print("Working on it with Ollama")
        try:
            result = {"job_id": job["job_id"], "response": call_ollama(job["prompt"], job.get("images"))}
        except Exception as e:
            result = {"job_id": job["job_id"], "error": str(e)}

        print("############ KAFKA STEP 4 #########")
        print("Sending result to Kafka")
        producer.produce(RESULTS_TOPIC, key=job["job_id"], value=json.dumps(result))
        producer.flush()
        print("Job done:", job["job_id"])


if __name__ == "__main__":
    threading.Thread(target=kafka_worker, daemon=True).start()
    app.run(host="0.0.0.0", port=5010, debug=False)