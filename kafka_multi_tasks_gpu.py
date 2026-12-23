import time
import uuid
from concurrent.futures import ThreadPoolExecutor

import requests
from flask import Flask, jsonify, request

OLLAMA_URL = "http://localhost:11434/api/generate"
MODEL = "gemma4:e4b"
MAX_WORKERS = 2

app = Flask(__name__)
pool = ThreadPoolExecutor(max_workers=MAX_WORKERS)
results = {}

"""
Sends one prompt to Ollama in a background thread.
It stores the output or error, along with the time taken.
"""
def run_llm(task_id, task, prompt):
    start = time.time()
    print(f"[{time.strftime('%X')}] START {task}")
    try:
        response = requests.post(OLLAMA_URL, json={
            "model": MODEL, "prompt": prompt, "stream": False, "think": False,
            "options": {"num_predict": 2048}
        }, timeout=900)
        if not response.ok:
            print(response.text)
        response.raise_for_status()
        result = {"status": "ok", "output": response.json()["response"]}
    except Exception as e:
        result = {"status": "error", "output": str(e)}

    result["seconds"] = round(time.time() - start, 1)
    results[task_id] = result
    print(f"[{time.strftime('%X')}] DONE  {task} ({result['status']}, {result['seconds']}s)")

"""
Handles POST /submit, queuing the task in a 2-worker thread pool.
It returns a task ID immediately.
"""
@app.post("/submit")
def submit():
    data = request.get_json()
    task_id = str(uuid.uuid4())
    pool.submit(run_llm, task_id, data["task"], data["prompt"])
    return jsonify({"task_id": task_id}), 202

"""
Handles GET /result/<task_id>.
It returns the finished result, or pending if there isn't one yet (including for unknown IDs).
"""
@app.get("/result/<task_id>")
def result(task_id):
    return jsonify(results.get(task_id, {"status": "pending"}))


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5005, threaded=True)