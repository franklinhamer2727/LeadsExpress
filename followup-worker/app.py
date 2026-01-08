import os
import json
import time
import threading
import logging
from datetime import datetime, timezone

from flask import Flask, request, Response
from google.cloud import firestore, pubsub_v1
from google.auth import default as google_auth_default
from googleapiclient.discovery import build

logging.basicConfig(level=logging.INFO)
app = Flask(__name__)
app.logger.setLevel(logging.INFO)

# ===== ENV =====
TOPIC_OUTBOUND = os.getenv("TOPIC_OUTBOUND", "wa-outbound")
COL_CONV = os.getenv("COL_CONV", "conversations")
COL_LEADS = os.getenv("COL_LEADS", "leads")

SHEET_ID = os.getenv("SHEET_ID", "").strip()
SHEET_RANGE = os.getenv("SHEET_RANGE", "messages!A:C").strip()
SHEET_CACHE_TTL_SECONDS = int(os.getenv("SHEET_CACHE_TTL_SECONDS", "300"))

FAIL_MESSAGE = os.getenv(
    "FAIL_MESSAGE",
    "En este momento el servicio no se encuentra disponible, perdón por las molestias. 🙏"
).strip()

# Followup keys (Sheet)
KEY_FU_ASK_INTEREST = os.getenv("KEY_FU_ASK_INTEREST", "FOLLOWUP_ASK_INTEREST_24H").strip()
KEY_FU_DONE = os.getenv("KEY_FU_DONE", "FOLLOWUP_DONE_24H").strip()

# ===== Clients =====
db = firestore.Client()
publisher = pubsub_v1.PublisherClient()

# ===== Sheet cache =====
_SHEET_LOCK = threading.Lock()
_SHEET_CACHE = {"loaded_at": 0.0, "messages": {}, "ok": False}


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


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


class _SafeDict(dict):
    def __missing__(self, key):
        # Mejor que mostrar {key} al cliente: devolvemos vacío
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


def _publish_outbound(to: str, body: str, trace: dict):
    outbound = {
        "to": to,
        "type": "text",
        "text": {"body": body},
        "trace": trace or {},
    }
    publisher.publish(
        _topic_path(),
        json.dumps(outbound).encode("utf-8"),
        source="followup-worker",
        content_type="application/json",
    )


def _claim_followup(ref: firestore.DocumentReference, lock_seconds: int = 180) -> dict | None:
    """
    Idempotencia/lock básico:
    - scheduled -> sending (lock)
    - sending reciente -> no (provoca retry)
    - canceled/sent -> no
    """
    tx = db.transaction()

    @firestore.transactional
    def _do(transaction):
        snap = ref.get(transaction=transaction)
        if not snap.exists:
            return None

        d = snap.to_dict() or {}
        status = d.get("status", "")

        # No hacemos nada si ya no aplica
        if status in ("canceled", "sent"):
            return None

        now = datetime.now(timezone.utc)
        now_iso = now.isoformat()

        # Si está "sending" pero muy reciente, forzamos retry (para evitar doble envío)
        if status == "sending":
            locked_at = d.get("lockedAt", "")
            try:
                locked_ts = datetime.fromisoformat(locked_at.replace("Z", "+00:00"))
                if (now - locked_ts).total_seconds() < lock_seconds:
                    # señal para retry
                    return {"__locked__": True}
            except Exception:
                # si no parsea, lo tratamos como reintento
                pass

        # Claim
        transaction.update(ref, {
            "status": "sending",
            "lockedAt": now_iso,
            "attempts": firestore.Increment(1),
            "updatedAt": now_iso,
        })
        return d

    return _do(tx)


@app.post("/task/followup")
def handle_followup_task():
    payload = request.get_json(silent=True) or {}
    phone = (payload.get("phone") or "").strip()
    followup_id = (payload.get("followup_id") or "").strip()

    app.logger.info(json.dumps({"msg": "task_received", "phone": phone, "followup_id": followup_id}))

    if not phone or not followup_id:
        return Response("OK", status=200)

    ref = db.collection(COL_CONV).document(phone).collection("followups").document(followup_id)

    try:
        d = _claim_followup(ref)
        if not d:
            return Response("OK", status=200)

        # Si está locked (sending reciente) => 500 para que Cloud Tasks reintente
        if d.get("__locked__"):
            return Response("RETRY", status=500)

        # Variables para template
        name = (d.get("vars") or {}).get("name", "")
        choice = (d.get("vars") or {}).get("choice", "")

        kind = (d.get("kind") or "").upper()
        if kind == "ASK_INTEREST":
            key = d.get("messageKey") or KEY_FU_ASK_INTEREST
        elif kind == "DONE":
            key = d.get("messageKey") or KEY_FU_DONE
        else:
            key = d.get("messageKey") or KEY_FU_DONE

        text = _msg(key, name=name, choice=choice, phone=phone)

        _publish_outbound(
            to=phone,
            body=text,
            trace={"followup_id": followup_id, "kind": kind},
        )

        ref.set({
            "status": "sent",
            "sentAt": _utc_now_iso(),
            "updatedAt": _utc_now_iso(),
        }, merge=True)

        app.logger.info(json.dumps({"msg": "followup_sent", "phone": phone, "followup_id": followup_id}))
        return Response("OK", status=200)

    except Exception:
        app.logger.exception("followup_failed")
        # Reintenta (Cloud Tasks backoff)
        return Response("RETRY", status=500)


@app.get("/health")
def health():
    return "ok", 200
