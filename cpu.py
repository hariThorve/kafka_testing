import base64
import io
import os
import sys
import requests
from PIL import Image

GPU_URL = "http://localhost:5010/chat"
IMAGE_PATH = "invoice.webp"


def load_image_base64(image_path):
    img = Image.open(image_path).convert("RGB")
    buffer = io.BytesIO()
    img.save(buffer, format="PNG")
    return base64.b64encode(buffer.getvalue()).decode()


def ollama_extraction(image_path):
    print("Step 1: Ollama extraction started")
    image = load_image_base64(image_path)

    payload = {
        "prompt": "Extract all key-value pairs from this document as JSON.",
        "images": [image],
    }
    resp = requests.post(GPU_URL, json=payload, timeout=300)
    if resp.status_code != 200:
        raise Exception(resp.text)
    result = resp.json()["response"]

    print("Step 1: Ollama extraction done")
    return result


def addition(a, b):
    return a + b


def subtraction(a, b):
    return a - b


def multiplication(a, b):
    return a * b


def reverse_text(text):
    return text[::-1]


def run_simple_functions():
    print("Step 2: Addition")
    print("Result:", addition(10, 5))

    print("Step 3: Subtraction")
    print("Result:", subtraction(10, 5))

    print("Step 4: Multiplication")
    print("Result:", multiplication(10, 5))

    print("Step 5: Reverse text")
    print("Result:", reverse_text("pipeline"))


def main():
    image_path = sys.argv[1] if len(sys.argv) > 1 else IMAGE_PATH
    if not os.path.exists(image_path):
        raise FileNotFoundError(f"Image not found: {image_path[:100]}")

    extraction = ollama_extraction(image_path)
    print("Extraction output:", extraction)

    run_simple_functions()
    print("Pipeline finished")


if __name__ == "__main__":
    main()