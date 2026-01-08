# lead-processor.py
import os
import json
import base64
import time
import threading
from datetime import datetime, timezone
import logging

from flask import Flask, request, Response
from google.cloud import pubsub_v1, firestore
from google.auth import default as google_auth_default
from googleapiclient.discovery import build
from google.api_core.exceptions import AlreadyExists

logging.basicConfig(level=logging.INFO)
app = Flask(__name__)
app.logger.setLevel(logging.INFO)

# ===== ENV VARS (App) =====
TOPIC_OUTBOUND = os.getenv("TOPIC_OUTBOUND", "wa-outbound")
COL_LEADS = os.getenv("COL_LEADS", "leads")
COL_EVENTS = os.getenv("COL_EVENTS", "events")
COL_CONV = os.getenv("COL_CONV", "conversations")

# ===== ENV VARS (Google Sheets) =====
# Tu Google Sheet será tu "CMS" de textos
SHEET_ID = os.getenv("SHEET_ID", "1BvxyAHED9ep3K4JEE6mXhcYYWVIwRrl2EojYgaFL6-U").strip()  # requerido
SHEET_RANGE = os.getenv("SHEET_RANGE", "messages!A:C").strip()  # key,text,active
SHEET_CACHE_TTL_SECONDS = int(os.getenv("SHEET_CACHE_TTL_SECONDS", "300"))  # 5 min por defecto

# Mensaje único si el Sheet falla / no se puede leer / está vacío / falta el key
FAIL_MESSAGE = os.getenv(
    "FAIL_MESSAGE",
    "En este momento el servicio no se encuentra disponible, perdón por las molestias. 🙏"
).strip()

# ===== Clients =====
publisher = pubsub_v1.PublisherClient()
db = firestore.Client()

# ===== Sheet cache (por instancia Cloud Run) =====
_SHEET_LOCK = threading.Lock()
_SHEET_CACHE = {"loaded_at": 0.0, "messages": {}, "ok": False}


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


class _SafeDict(dict):
    def __missing__(self, key):
        # si falta una variable en el template, no crashea
        return "{" + key + "}"


def _format_template(template: str, **kwargs) -> str:
    if not template:
        return ""
    try:
        return template.format_map(_SafeDict(kwargs))
    except Exception:
        return template


def _sheets_service():
    # ADC (Cloud Run / local con gcloud auth) + scope readonly
    creds, _ = google_auth_default(scopes=["https://www.googleapis.com/auth/spreadsheets.readonly"])
    return build("sheets", "v4", credentials=creds, cache_discovery=False)


def _load_messages_from_sheet() -> dict:
    """
    Lee SHEET_RANGE (ej: messages!A:C) con header: key, text, active
    Devuelve {key: text} solo de filas activas.
    """
    if not SHEET_ID:
        # si no configuraste SHEET_ID, forzamos fail message (sin fallback)
        return {}

    svc = _sheets_service()
    resp = svc.spreadsheets().values().get(
        spreadsheetId=SHEET_ID,
        range=SHEET_RANGE,
        majorDimension="ROWS",
    ).execute()

    rows = resp.get("values", []) or []
    if len(rows) < 2:
        return {}

    header = [h.strip().lower() for h in rows[0]]

    # esperamos: key, text, active
    try:
        i_key = header.index("key")
        i_text = header.index("text")
        i_active = header.index("active")
    except ValueError:
        # si no hay header como esperamos, asumimos A:key B:text C:active
        i_key, i_text, i_active = 0, 1, 2

    out = {}
    for r in rows[1:]:
        if len(r) <= i_text:
            continue

        key = (r[i_key] if len(r) > i_key else "").strip()
        text = (r[i_text] if len(r) > i_text else "")
        active = (r[i_active] if len(r) > i_active else "TRUE").strip().upper()

        if not key:
            continue
        if active in ("FALSE", "0", "NO"):
            continue

        out[key] = text

    return out


def _get_messages_cached() -> dict:
    now = time.time()
    with _SHEET_LOCK:
        # si sigue vigente y estaba OK, usamos cache
        if (now - _SHEET_CACHE["loaded_at"]) < SHEET_CACHE_TTL_SECONDS and _SHEET_CACHE["ok"]:
            return _SHEET_CACHE["messages"]

        # recarga
        try:
            msgs = _load_messages_from_sheet()
            _SHEET_CACHE["messages"] = msgs or {}
            _SHEET_CACHE["loaded_at"] = now
            _SHEET_CACHE["ok"] = bool(msgs)  # si viene vacío => no ok
            return _SHEET_CACHE["messages"]
        except Exception:
            app.logger.exception("sheet_load_failed")
            _SHEET_CACHE["messages"] = {}
            _SHEET_CACHE["loaded_at"] = now
            _SHEET_CACHE["ok"] = False
            return {}


def _msg(key: str, **kwargs) -> str:
    """
    Obtiene el texto del Sheet.
    - Si el Sheet falla o está vacío => FAIL_MESSAGE
    - Si el key no existe => FAIL_MESSAGE
    """
    msgs = _get_messages_cached()
    if not msgs:
        return FAIL_MESSAGE

    template = msgs.get(key)
    if not template:
        return FAIL_MESSAGE

    return _format_template(template, **kwargs)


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

    now_iso = _utc_now_iso()

    # 1) Idempotencia atómica: create() falla si ya existe
    ev_ref = db.collection(COL_EVENTS).document(wamid)
    try:
        ev_ref.create(
            {
                "wamid": wamid,
                "from": wa_from,
                "text": text,
                "processedAt": now_iso,
            }
        )
    except AlreadyExists:
        app.logger.info(json.dumps({"msg": "duplicate_ignored", "wamid": wamid}))
        return Response("OK", status=200)

    # 2) Upsert lead
    lead_ref = db.collection(COL_LEADS).document(wa_from)
    lead_ref.set(
        {
            "phone": wa_from,
            "lastInboundText": text,
            "lastInboundAt": now_iso,
            "stage": "NEW",
            "score": 0,
            "updatedAt": now_iso,
        },
        merge=True,
    )

    # 3) Estado conversación básico
    conv_ref = db.collection(COL_CONV).document(wa_from)
    conv = conv_ref.get()
    state = (conv.to_dict() or {}).get("state", "START")

    app.logger.info(json.dumps({"msg": "conv_state", "from": wa_from, "state": state, "text": text}))

    # ===== Normalización + reset global =====
    normalized = text.lower().strip()

    if normalized in ("hola", "hola!", "holaa", "buenas", "buenos dias", "buenas tardes", "buenas noches"):
        state = "START"
        conv_ref.set({"state": "START", "updatedAt": now_iso}, merge=True)

    # 4) Reglas MVP conversacionales (textos desde Sheet)
    outbound_text = None
    next_state = None

    if state == "START":
        outbound_text = _msg("START_ASK_NAME")
        next_state = "ASK_NAME"
        conv_ref.set({"state": next_state, "updatedAt": now_iso}, merge=True)
        lead_ref.set({"stage": "CONTACTED", "updatedAt": now_iso}, merge=True)

    elif state == "ASK_NAME":
        if len(text) >= 2:
            outbound_text = _msg("ASK_INTEREST_MENU", name=text)
            next_state = "ASK_INTEREST"
            conv_ref.set({"state": next_state, "updatedAt": now_iso}, merge=True)
            lead_ref.set({"name": text, "stage": "QUALIFYING", "updatedAt": now_iso}, merge=True)
        else:
            outbound_text = _msg("ASK_NAME_RETRY")

    elif state == "ASK_INTEREST":
        choice_map = {"1": "PRECIOS", "2": "SOPORTE", "3": "ASESOR"}
        choice = choice_map.get(normalized)

        if choice:
            outbound_text = _msg("ASK_INTEREST_CHOICE_ACK", choice=choice)
            next_state = "DONE"
            conv_ref.set({"state": next_state, "choice": choice, "updatedAt": now_iso}, merge=True)
            lead_ref.set({"interest": choice, "updatedAt": now_iso}, merge=True)
        else:
            outbound_text = _msg("ASK_INTEREST_OTHER")
            next_state = "DONE"
            conv_ref.set({"state": next_state, "updatedAt": now_iso}, merge=True)
            lead_ref.set({"interest_raw": text, "updatedAt": now_iso}, merge=True)

    else:
        outbound_text = _msg("FALLBACK_RESTART")

    # 5) Publicar orden a wa-outbound si hay respuesta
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
                        "next_state": next_state,
                    }
                )
            )
        except Exception:
            app.logger.exception("pubsub_publish_failed")

    return Response("OK", status=200)


@app.route("/health", methods=["GET"])
def health():
    return "ok", 200
