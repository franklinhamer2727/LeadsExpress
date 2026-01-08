import os
import json
import base64
import logging
from datetime import datetime, timezone

import requests
from flask import Flask, request, Response
from google.cloud import firestore

logging.basicConfig(level=logging.INFO)

app = Flask(__name__)
app.logger.setLevel(logging.INFO)

# ===== ENV VARS =====
WA_TOKEN = os.getenv("WA_TOKEN", "EAAQYd19Yt1EBQfl0muRNQFmUgLHNO476nBDlBV4D6WV7Xf8zzWC7vQ2g5laxoxZA1u13eoL6lL1x0VYjailKxbnYv0ZAeHuOPZAQmjCFnqmO2TsH3PhZCXifFNFaJYOJSK7Vd4Ye58eF4N7hYPQZBYj8ZAqarVs3J2fZCeQjfVtA0TqHkcGVyRDjep9S7ubbTAPEBZChISGRPfYZCLsHLUQ33ZBFJkTLOdAoejuPupfQcBSLXCEZBGZBBepZAR5ZCTerD5ithNwRZBjDv6zrC9JsUOR3ZClLTWh1")  # Ideal: inyectado desde Secret Manager
WA_PHONE_NUMBER_ID = os.getenv("WA_PHONE_NUMBER_ID", "980434315149667")  # phone_number_id de Meta
WA_GRAPH_VERSION = os.getenv("WA_GRAPH_VERSION", "v24.0")

# Colección para idempotencia (evitar duplicados por retries)
COL_SENT = os.getenv("COL_SENT", "outbound_events")

# ===== Clients =====
db = firestore.Client()

def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()

def _decode_pubsub_push(envelope: dict) -> dict:
    """
    Pub/Sub push payload:
    { "message": { "data": "base64...", "messageId": "...", "attributes": {...} }, "subscription": "..." }
    """
    msg = (envelope or {}).get("message", {})
    data_b64 = msg.get("data", "")
    if not data_b64:
        return {}

    raw = base64.b64decode(data_b64).decode("utf-8", errors="replace")
    try:
        return json.loads(raw)
    except Exception:
        return {}

def _pubsub_message_id(envelope: dict) -> str:
    return ((envelope or {}).get("message", {}) or {}).get("messageId", "")

def _whatsapp_messages_url() -> str:
    if not WA_PHONE_NUMBER_ID:
        raise RuntimeError("Falta WA_PHONE_NUMBER_ID.")
    return f"https://graph.facebook.com/{WA_GRAPH_VERSION}/{WA_PHONE_NUMBER_ID}/messages"

def _send_whatsapp(payload: dict) -> requests.Response:
    if not WA_TOKEN:
        raise RuntimeError("Falta WA_TOKEN (token de WhatsApp Cloud API).")

    headers = {
        "Authorization": f"Bearer {WA_TOKEN}",
        "Content-Type": "application/json",
    }
    return requests.post(
        _whatsapp_messages_url(),
        headers=headers,
        json=payload,
        timeout=20,
    )

def _build_wa_payload(outbound: dict) -> dict:
    """
    Tu lead-processor publica algo como:
    {
      "to": "51975682160",
      "type": "text",
      "text": {"body": "Hola ..."},
      "trace": {"wamid": "..."}
    }
    """
    to = outbound.get("to", "")
    msg_type = outbound.get("type", "text")

    if not to:
        raise ValueError("Outbound inválido: falta 'to'.")

    if msg_type == "text":
        body = ((outbound.get("text") or {}).get("body")) or ""
        if not body:
            raise ValueError("Outbound inválido: falta text.body.")
        return {
            "messaging_product": "whatsapp",
            "to": to,
            "type": "text",
            "text": {"body": body},
        }

    # Soporte opcional: templates (para fuera de ventana 24h)
    if msg_type == "template":
        tmpl = outbound.get("template") or {}
        name = tmpl.get("name")
        language = tmpl.get("language") or {"code": "es"}
        components = tmpl.get("components")  # opcional

        if not name:
            raise ValueError("Outbound template inválido: falta template.name.")

        wa = {
            "messaging_product": "whatsapp",
            "to": to,
            "type": "template",
            "template": {
                "name": name,
                "language": language,
            },
        }
        if components:
            wa["template"]["components"] = components
        return wa

    raise ValueError(f"Outbound inválido: type no soportado: {msg_type}")

@app.post("/pubsub")
def handle_pubsub():
    envelope = request.get_json(silent=True) or {}
    outbound = _decode_pubsub_push(envelope)
    mid = _pubsub_message_id(envelope)

    app.logger.info(json.dumps({
        "msg": "outbound_received",
        "pubsub_message_id": mid,
        "keys": list((outbound or {}).keys())
    }))

    if not outbound:
        # No data => ack para que Pub/Sub no reintente infinito
        return Response("OK", status=200)

    # ===== Idempotencia (por Pub/Sub messageId) =====
    if mid:
        ref = db.collection(COL_SENT).document(mid)
        if ref.get().exists:
            app.logger.info(json.dumps({"msg": "duplicate_pubsub_ignored", "pubsub_message_id": mid}))
            return Response("OK", status=200)

    # ===== Construye payload WhatsApp =====
    try:
        wa_payload = _build_wa_payload(outbound)
    except Exception as e:
        app.logger.exception("build_payload_failed")
        # Error de datos => no tiene sentido reintentar
        if mid:
            db.collection(COL_SENT).document(mid).set({
                "status": "invalid_payload",
                "error": str(e),
                "outbound": outbound,
                "createdAt": _utc_now_iso(),
            })
        return Response("OK", status=200)

    # ===== Envía a WhatsApp Cloud API =====
    try:
        resp = _send_whatsapp(wa_payload)

        # Decide reintento o no según status
        status = resp.status_code
        body_text = resp.text[:2000]  # evita logs gigantes

        app.logger.info(json.dumps({
            "msg": "wa_api_response",
            "status": status,
            "to": wa_payload.get("to"),
            "type": wa_payload.get("type"),
            "pubsub_message_id": mid,
            "resp": body_text,
        }))

        # Guardar resultado (también sirve como marca de idempotencia)
        if mid:
            db.collection(COL_SENT).document(mid).set({
                "status": "sent" if 200 <= status < 300 else "failed",
                "httpStatus": status,
                "to": wa_payload.get("to"),
                "type": wa_payload.get("type"),
                "trace": outbound.get("trace"),
                "createdAt": _utc_now_iso(),
                "resp": body_text,
            })

        # Reintentar en casos típicos
        if status in (429,) or (500 <= status < 600):
            return Response("RETRY", status=500)

        # 4xx (400/401/403...) normalmente son configuración/datos => no reintentar infinito
        if status >= 400:
            return Response("OK", status=200)

        return Response("OK", status=200)

    except Exception as e:
        app.logger.exception("wa_send_failed")
        # Error de red/timeout => reintentar
        return Response("RETRY", status=500)

@app.get("/health")
def health():
    return "ok", 200
