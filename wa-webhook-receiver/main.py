import os
import json
import hmac
import hashlib
from flask import Flask, request, Response
from google.cloud import pubsub_v1
from google.auth import default as google_auth_default


app = Flask(__name__)

# Env vars
VERIFY_TOKEN = os.getenv("TU_VERIFY_TOKEN", "")
PUBSUB_TOPIC = os.getenv("PUBSUB_TOPIC", "wa-events")
APP_SECRET = os.getenv("APP_SECRET", "")  # opcional (firma). Déjalo vacío si no lo usarás.

publisher = pubsub_v1.PublisherClient()

def _topic_path() -> str:
    project_id = os.getenv("GOOGLE_CLOUD_PROJECT") or os.getenv("GCP_PROJECT")
    if not project_id:
        _, project_id = google_auth_default()

    if not project_id:
        raise RuntimeError("No se pudo determinar el project_id (ni env var ni google.auth.default()).")

    return publisher.topic_path(project_id, PUBSUB_TOPIC)

def verify_signature(raw_body: bytes, signature_header: str) -> bool:
    """
    Verificación opcional de firma tipo Graph Webhooks:
    header: X-Hub-Signature-256: sha256=<hex>
    """
    if not APP_SECRET:
        return True  # si no configuraste firma, no bloqueamos
    if not signature_header or not signature_header.startswith("sha256="):
        return False

    received = signature_header.split("=", 1)[1].strip()
    expected = hmac.new(APP_SECRET.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(received, expected)

@app.get("/webhook")
def webhook_verify():
    """
    Meta verification:
    - hub.mode=subscribe
    - hub.verify_token=...
    - hub.challenge=...
    Debes devolver hub.challenge si el token coincide.
    """
    mode = request.args.get("hub.mode", "")
    token = request.args.get("hub.verify_token", "")
    challenge = request.args.get("hub.challenge", "")

    if mode == "subscribe" and token == VERIFY_TOKEN and challenge:
        return Response(challenge, status=200, mimetype="text/plain")

    return Response("Verification failed", status=403, mimetype="text/plain")

@app.post("/webhook")
def webhook_events():
    """
    Recibe eventos, valida mínimo, loguea y encola en Pub/Sub.
    Responde 200 rápido (no lógica pesada).
    """
    raw_body = request.get_data()  # bytes
    sig_header = request.headers.get("X-Hub-Signature-256", "")

    if not verify_signature(raw_body, sig_header):
        return Response("Invalid signature", status=403, mimetype="text/plain")

    # Log simple (Cloud Logging lo captura)
    try:
        payload = json.loads(raw_body.decode("utf-8") or "{}")
    except Exception:
        return Response("Invalid JSON", status=400, mimetype="text/plain")

    # Publica “tal cual” el evento (en el worker haces el parsing/normalización)
    try:
        future = publisher.publish(
            _topic_path(),
            json.dumps(payload).encode("utf-8"),
            source="whatsapp-webhook",
            content_type="application/json",
        )
        # NO esperamos future.result() para responder rápido
    except Exception as e:
        # Si Pub/Sub falla, es mejor devolver 500 para que Meta reintente
        print({"level": "error", "msg": "pubsub_publish_failed", "error": str(e)})
        return Response("Queue error", status=500, mimetype="text/plain")

    print({"level": "info", "msg": "event_enqueued", "topic": PUBSUB_TOPIC})
    return Response("OK", status=200, mimetype="text/plain")

@app.get("/healthz")
def healthz():
    return Response("ok", status=200, mimetype="text/plain")
