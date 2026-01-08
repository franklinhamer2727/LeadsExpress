# lead-processor.py
import os
import json
import base64
import time
import threading
from datetime import datetime, timezone, timedelta
import logging

from flask import Flask, request, Response
from google.cloud import pubsub_v1, firestore, tasks_v2
from google.auth import default as google_auth_default
from googleapiclient.discovery import build
from google.api_core.exceptions import AlreadyExists
from google.protobuf import timestamp_pb2

logging.basicConfig(level=logging.INFO)
app = Flask(__name__)
app.logger.setLevel(logging.INFO)

# ===== ENV VARS (App) =====
TOPIC_OUTBOUND = os.getenv("TOPIC_OUTBOUND", "wa-outbound")
COL_LEADS = os.getenv("COL_LEADS", "leads")
COL_EVENTS = os.getenv("COL_EVENTS", "events")
COL_CONV = os.getenv("COL_CONV", "conversations")

# ===== ENV VARS (Sheets) =====
SHEET_ID = os.getenv("SHEET_ID", "").strip()
SHEET_RANGE = os.getenv("SHEET_RANGE", "messages!A:C").strip()
SHEET_CACHE_TTL_SECONDS = int(os.getenv("SHEET_CACHE_TTL_SECONDS", "300"))

FAIL_MESSAGE = os.getenv(
    "FAIL_MESSAGE",
    "En este momento el servicio no se encuentra disponible, perdón por las molestias. 🙏"
).strip()

# ===== ENV VARS (Cloud Tasks Follow-ups) =====
TASKS_LOCATION = os.getenv("TASKS_LOCATION", "us-central1").strip()
TASKS_QUEUE = os.getenv("TASKS_QUEUE", "wa-followups").strip()
FOLLOWUP_WORKER_URL = os.getenv("FOLLOWUP_WORKER_URL", "").strip()  # requerido
FOLLOWUP_DELAY_SECONDS = int(os.getenv("FOLLOWUP_DELAY_SECONDS", "82800"))  # 23h default

TASKS_OIDC_SA = os.getenv("TASKS_OIDC_SA", "").strip()  # si vacío, usa el mismo SA del servicio

FOLLOWUP_KEY_ASK_INTEREST = os.getenv("FOLLOWUP_KEY_ASK_INTEREST", "FOLLOWUP_ASK_INTEREST_24H").strip()
FOLLOWUP_KEY_DONE = os.getenv("FOLLOWUP_KEY_DONE", "FOLLOWUP_DONE_24H").strip()

# ===== Clients =====
publisher = pubsub_v1.PublisherClient()
db = firestore.Client()
tasks_client = tasks_v2.CloudTasksClient()

# ===== Sheet cache =====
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
        # no mostramos {key} al usuario, devolvemos vacío
        return ""


def _format_template(template: str, **kwargs) -> str:
    if not template:
        return ""
    try:
        return template.format_map(_SafeDict(kwargs))
    except Exception:
        return template


def _sheets_service():
    creds, _ = google_auth_default(scopes=["https://www.googleapis.com/auth/spreadsheets.readonly"])
    return build("sheets", "v4", credentials=creds, cache_discovery=False)


def _load_messages_from_sheet() -> dict:
    if not SHEET_ID:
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
    try:
        i_key = header.index("key")
        i_text = header.index("text")
        i_active = header.index("active")
    except ValueError:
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
        if (now - _SHEET_CACHE["loaded_at"]) < SHEET_CACHE_TTL_SECONDS and _SHEET_CACHE["ok"]:
            return _SHEET_CACHE["messages"]

        try:
            msgs = _load_messages_from_sheet()
            _SHEET_CACHE["messages"] = msgs or {}
            _SHEET_CACHE["loaded_at"] = now
            _SHEET_CACHE["ok"] = bool(msgs)
            return _SHEET_CACHE["messages"]
        except Exception:
            app.logger.exception("sheet_load_failed")
            _SHEET_CACHE["messages"] = {}
            _SHEET_CACHE["loaded_at"] = now
            _SHEET_CACHE["ok"] = False
            return {}


def _msg(key: str, **kwargs) -> str:
    msgs = _get_messages_cached()
    if not msgs:
        return FAIL_MESSAGE
    template = msgs.get(key)
    if not template:
        return FAIL_MESSAGE
    return _format_template(template, **kwargs)


# ===== Followups (Cloud Tasks) =====
def _tasks_parent() -> str:
    return tasks_client.queue_path(_project_id(), TASKS_LOCATION, TASKS_QUEUE)


def _schedule_time_proto(delay_seconds: int) -> timestamp_pb2.Timestamp:
    run_at = datetime.now(timezone.utc) + timedelta(seconds=delay_seconds)
    ts = timestamp_pb2.Timestamp()
    ts.FromDatetime(run_at)
    return ts


def _enqueue_followup(phone: str, kind: str, message_key: str, vars_payload: dict):
    """
    Crea:
    - Firestore: conversations/{phone}/followups/{followup_id} status=scheduled
    - Cloud Task: POST {FOLLOWUP_WORKER_URL}/task/followup {phone, followup_id}
    """
    if not FOLLOWUP_WORKER_URL:
        app.logger.error("FOLLOWUP_WORKER_URL no configurado; no se programan followups.")
        return

    now_iso = _utc_now_iso()
    followup_id = f"{kind.lower()}-{int(time.time())}"

    fu_ref = db.collection(COL_CONV).document(phone).collection("followups").document(followup_id)
    fu_ref.set({
        "followupId": followup_id,
        "phone": phone,
        "kind": kind,
        "status": "scheduled",
        "messageKey": message_key,
        "vars": vars_payload or {},
        "createdAt": now_iso,
        "updatedAt": now_iso,
        "runAt": (datetime.now(timezone.utc) + timedelta(seconds=FOLLOWUP_DELAY_SECONDS)).isoformat(),
    }, merge=True)

    body = json.dumps({"phone": phone, "followup_id": followup_id}).encode("utf-8")

    oidc_sa = TASKS_OIDC_SA or os.getenv("K_SERVICE_ACCOUNT", "")  # fallback
    if not oidc_sa:
        # En Cloud Run normalmente no viene K_SERVICE_ACCOUNT, así que usa explícitamente TASKS_OIDC_SA
        oidc_sa = TASKS_OIDC_SA

    task = {
        "http_request": {
            "http_method": tasks_v2.HttpMethod.POST,
            "url": f"{FOLLOWUP_WORKER_URL.rstrip('/')}/task/followup",
            "headers": {"Content-Type": "application/json"},
            "body": body,
        },
        "schedule_time": _schedule_time_proto(FOLLOWUP_DELAY_SECONDS),
    }

    # OIDC token (recomendado)
    if oidc_sa:
        task["http_request"]["oidc_token"] = {"service_account_email": oidc_sa}

    created = tasks_client.create_task(request={"parent": _tasks_parent(), "task": task})

    fu_ref.set({
        "taskName": created.name,
        "taskScheduled": True,
        "updatedAt": _utc_now_iso(),
    }, merge=True)

    app.logger.info(json.dumps({
        "msg": "followup_enqueued",
        "phone": phone,
        "kind": kind,
        "followup_id": followup_id,
        "taskName": created.name,
        "delay_seconds": FOLLOWUP_DELAY_SECONDS,
    }))


def _invalidate_followups(phone: str):
    """
    Invalida followups pendientes marcándolos canceled.
    (No borramos task para evitar permisos extra; el worker verifica status y no envía.)
    """
    try:
        fu_coll = db.collection(COL_CONV).document(phone).collection("followups")
        scheduled = fu_coll.where("status", "==", "scheduled").stream()
        now_iso = _utc_now_iso()
        n = 0
        for doc in scheduled:
            doc.reference.set({"status": "canceled", "updatedAt": now_iso}, merge=True)
            n += 1
        if n:
            app.logger.info(json.dumps({"msg": "followups_invalidated", "phone": phone, "count": n}))
    except Exception:
        app.logger.exception("invalidate_followups_failed")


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

    try:
        app.logger.info(json.dumps({"msg": "event_received", "event_keys": list((event or {}).keys())}))
    except Exception:
        app.logger.info('{"msg":"event_received","event_keys_error":true}')

    wa = _extract_whatsapp_message(event)

    try:
        app.logger.info(json.dumps({"msg": "wa_extracted", "wa": wa}))
    except Exception:
        app.logger.info('{"msg":"wa_extracted","wa_error":true}')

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

    # 1) Idempotencia por wamid
    ev_ref = db.collection(COL_EVENTS).document(wamid)
    try:
        ev_ref.create({"wamid": wamid, "from": wa_from, "text": text, "processedAt": now_iso})
    except AlreadyExists:
        app.logger.info(json.dumps({"msg": "duplicate_ignored", "wamid": wamid}))
        return Response("OK", status=200)

    # ✅ Si llegó mensaje nuevo => invalida followups pendientes
    _invalidate_followups(wa_from)

    # 2) Upsert lead
    lead_ref = db.collection(COL_LEADS).document(wa_from)
    lead_ref.set({
        "phone": wa_from,
        "lastInboundText": text,
        "lastInboundAt": now_iso,
        "stage": "NEW",
        "score": 0,
        "updatedAt": now_iso,
    }, merge=True)

    # 3) Estado conversación
    conv_ref = db.collection(COL_CONV).document(wa_from)
    conv = conv_ref.get()
    state = (conv.to_dict() or {}).get("state", "START")

    app.logger.info(json.dumps({"msg": "conv_state", "from": wa_from, "state": state, "text": text}))

    normalized = text.lower().strip()
    if normalized in ("hola", "hola!", "holaa", "buenas", "buenos dias", "buenas tardes", "buenas noches"):
        state = "START"
        conv_ref.set({"state": "START", "updatedAt": now_iso}, merge=True)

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

            # ✅ Programa followup 23h/24h si no responde
            _enqueue_followup(
                phone=wa_from,
                kind="ASK_INTEREST",
                message_key=FOLLOWUP_KEY_ASK_INTEREST,
                vars_payload={"name": text},
            )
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

            # ✅ Programa followup después de calificar
            lead = lead_ref.get().to_dict() or {}
            _enqueue_followup(
                phone=wa_from,
                kind="DONE",
                message_key=FOLLOWUP_KEY_DONE,
                vars_payload={"name": lead.get("name", ""), "choice": choice},
            )
        else:
            outbound_text = _msg("ASK_INTEREST_OTHER")
            next_state = "DONE"
            conv_ref.set({"state": next_state, "updatedAt": now_iso}, merge=True)
            lead_ref.set({"interest_raw": text, "updatedAt": now_iso}, merge=True)

            lead = lead_ref.get().to_dict() or {}
            _enqueue_followup(
                phone=wa_from,
                kind="DONE",
                message_key=FOLLOWUP_KEY_DONE,
                vars_payload={"name": lead.get("name", ""), "choice": ""},
            )

    else:
        outbound_text = _msg("FALLBACK_RESTART")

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
            future.result(timeout=10)

            app.logger.info(json.dumps({
                "msg": "outbound_enqueued",
                "to": wa_from,
                "wamid": wamid,
                "next_state": next_state,
            }))
        except Exception:
            app.logger.exception("pubsub_publish_failed")

    return Response("OK", status=200)


@app.route("/health", methods=["GET"])
def health():
    return "ok", 200
