import os
import json
import base64
from datetime import datetime, timezone
import logging
from flask import Flask, request, Response
from google.cloud import pubsub_v1, firestore
from google.auth import default as google_auth_default

logging.basicConfig(level=logging.INFO)
app = Flask(__name__)
app.logger.setLevel(logging.INFO)

TOPIC_OUTBOUND = os.getenv("TOPIC_OUTBOUND", "wa-outbound")
COL_LEADS = os.getenv("COL_LEADS", "leads")
COL_EVENTS = os.getenv("COL_EVENTS", "events")
COL_CONV = os.getenv("COL_CONV", "conversations")

# Clients
publisher = pubsub_v1.PublisherClient()
db = firestore.Client()


def _project_id() -> str:
    pid = os.getenv("GOOGLE_CLOUD_PROJECT") or os.getenv("GCP_PROJECT")
    if pid:
        return pid
    _, pid = google_auth_default()
    if not pid:
        raise RuntimeError("No se pudo determinar project_id.")
    return pid


def _topic_path() -> str:
    return publisher.topic_path(_project_id(), TOPIC_OUTBOUND)


def _decode_pubsub_push(envelope: dict) -> dict:
    """
    Pub/Sub push payload:
    { "message": { "data": "base64...", "attributes": {...} }, "subscription": "..." }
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


def _extract_whatsapp_message(event: dict) -> dict:
    """
    Extrae campos útiles de un evento WhatsApp Cloud API.
    Devuelve: {from, text, wamid, timestamp}
    """
    try:
        entry = event.get("entry", [])[0]
        changes = entry.get("changes", [])[0]
        value = changes.get("value", {})

        messages = value.get("messages", [])
        if not messages:
            return {}

        m0 = messages[0]
        wa_from = m0.get("from", "")
        wamid = m0.get("id", "")
        ts = m0.get("timestamp", "")

        text = ""
        if isinstance(m0.get("text"), dict):
            text = (m0.get("text") or {}).get("body", "") or ""

        return {"from": wa_from, "wamid": wamid, "text": text, "timestamp": ts}
    except Exception:
        return {}


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


@app.get("/routes")
def routes():
    return Response(
        json.dumps(sorted([str(r) for r in app.url_map.iter_rules()])),
        status=200,
        mimetype="application/json",
    )


@app.post("/pubsub")
def handle_pubsub():
    envelope = request.get_json(silent=True) or {}
    event = _decode_pubsub_push(envelope)

    # Debug: evento recibido
    try:
        app.logger.info(json.dumps({"msg": "event_received", "event_keys": list((event or {}).keys())}))
    except Exception:
        app.logger.info('{"msg":"event_received","event_keys_error":true}')

    wa = _extract_whatsapp_message(event)

    # Debug: extracción WhatsApp
    try:
        app.logger.info(json.dumps({"msg": "wa_extracted", "wa": wa}))
    except Exception:
        app.logger.info('{"msg":"wa_extracted","wa_error":true}')

    # Si no es "messages" (puede ser status), igual responde 200
    if not wa:
        app.logger.info(json.dumps({"msg": "no_message_payload"}))
        return Response("OK", status=200)

    wa_from = wa.get("from", "")
    wamid = wa.get("wamid", "")
    text = (wa.get("text") or "").strip()

    if not (wa_from and wamid):
        app.logger.info(json.dumps({"msg": "missing_from_or_wamid"}))
        return Response("OK", status=200)

    # 1) Idempotencia: si el wamid ya fue procesado, salimos
    ev_ref = db.collection(COL_EVENTS).document(wamid)
    if ev_ref.get().exists:
        app.logger.info(json.dumps({"msg": "duplicate_ignored", "wamid": wamid}))
        return Response("OK", status=200)

    # 2) Guardar evento (marca procesado)
    ev_ref.set(
        {
            "wamid": wamid,
            "from": wa_from,
            "text": text,
            "processedAt": _utc_now_iso(),
        }
    )

    # 3) Upsert lead
    lead_ref = db.collection(COL_LEADS).document(wa_from)
    lead_ref.set(
        {
            "phone": wa_from,
            "lastInboundText": text,
            "lastInboundAt": _utc_now_iso(),
            "stage": "NEW",
            "score": 0,
            "updatedAt": _utc_now_iso(),
        },
        merge=True,
    )

    # 4) Estado conversación básico
    conv_ref = db.collection(COL_CONV).document(wa_from)
    conv = conv_ref.get()
    state = (conv.to_dict() or {}).get("state", "START")

    # Debug: estado conversación
    app.logger.info(json.dumps({"msg": "conv_state", "from": wa_from, "state": state, "text": text}))

    # ===== NUEVO: Normalización + reset global =====
    normalized = text.lower().strip()
    now = _utc_now_iso()

    # Si el usuario escribe "hola" (o variantes) en cualquier estado, reinicia
    if normalized in ("hola", "hola!", "holaa", "buenas", "buenos dias", "buenas tardes", "buenas noches"):
        state = "START"
        conv_ref.set({"state": "START", "updatedAt": now}, merge=True)

    # 5) Reglas MVP conversacionales
    outbound_text = None

    if state == "START":
        outbound_text = "Hola 👋 Soy tu asistente. ¿Cuál es tu nombre?"
        conv_ref.set({"state": "ASK_NAME", "updatedAt": now}, merge=True)
        lead_ref.set({"stage": "CONTACTED", "updatedAt": now}, merge=True)

    elif state == "ASK_NAME":
        if len(text) >= 2:
            outbound_text = (
                f"¡Encantado, {text}! 😄\n"
                "¿Qué producto/servicio te interesa?\n"
                "1) Precios\n"
                "2) Soporte\n"
                "3) Hablar con un asesor\n\n"
                "Responde con 1, 2 o 3 (o escribe tu necesidad)."
            )
            conv_ref.set({"state": "ASK_INTEREST", "updatedAt": now}, merge=True)
            lead_ref.set({"name": text, "stage": "QUALIFYING", "updatedAt": now}, merge=True)
        else:
            outbound_text = "¿Me dices tu nombre, por favor? 🙂"

    elif state == "ASK_INTEREST":
        # Antes no respondías nada aquí: ahora sí
        choice_map = {"1": "PRECIOS", "2": "SOPORTE", "3": "ASESOR"}
        choice = choice_map.get(normalized)

        if choice:
            outbound_text = f"Perfecto ✅ Elegiste {choice}. ¿Me das un poco más de detalle para ayudarte mejor?"
            conv_ref.set({"state": "DONE", "choice": choice, "updatedAt": now}, merge=True)
            lead_ref.set({"interest": choice, "updatedAt": now}, merge=True)
        else:
            outbound_text = (
                "Genial ✅ Ya registré tu interés.\n"
                "¿Prefieres:\n"
                "1) Información rápida\n"
                "2) Cotización\n"
                "3) Llamada\n\n"
                "Responde 1, 2 o 3."
            )
            conv_ref.set({"state": "DONE", "updatedAt": now}, merge=True)
            lead_ref.set({"interest_raw": text, "updatedAt": now}, merge=True)

    else:
        outbound_text = "Hola 👋 ¿Quieres reiniciar? Escribe: hola"

    # 6) Publicar orden a wa-outbound si hay respuesta
    if outbound_text:
        outbound = {
            "to": wa_from,
            "type": "text",
            "text": {"body": outbound_text},
            "trace": {"wamid": wamid},
        }
        try:
            future = publisher.publish(
                _topic_path(),
                json.dumps(outbound).encode("utf-8"),
                source="lead-processor",
                content_type="application/json",
            )
            # Fuerza a que el error se vea en logs si el publish falla
            future.result(timeout=10)

            app.logger.info(
                json.dumps(
                    {
                        "msg": "outbound_enqueued",
                        "to": wa_from,
                        "wamid": wamid,
                        "next_state": (conv_ref.get().to_dict() or {}).get("state"),
                    }
                )
            )
        except Exception:
            app.logger.exception("pubsub_publish_failed")

    return Response("OK", status=200)


@app.route("/health", methods=["GET"])
def health():
    return "ok", 200
