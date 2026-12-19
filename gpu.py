import requests
from flask import Flask, request, jsonify

app = Flask(__name__)

OLLAMA_URL = "http://localhost:11434/api/chat"
MODEL = "gemma4:e4b"


@app.route("/chat", methods=["POST"])
def chat():
    print("Request accepted")
    body = request.get_json()
    message = {"role": "user", "content": body["prompt"]}
    if body.get("images"):
        message["images"] = body["images"]

    payload = {
        "model": body.get("model", MODEL),
        "messages": [message],
        "stream": False,
        "options": {"temperature": 0},
    }

    print("Working on it")
    resp = requests.post(OLLAMA_URL, json=payload, timeout=300)
    if resp.status_code != 200:
        print("Ollama failed:", resp.text)
        return jsonify({"error": resp.text}), resp.status_code

    print("Done, sending response")
    return jsonify({"response": resp.json()["message"]["content"]})


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5010)