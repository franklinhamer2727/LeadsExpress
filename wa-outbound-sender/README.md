# README — `wa-outbound-sender`

## 1) ¿Qué hace?

Servicio Cloud Run que recibe **push Pub/Sub (`wa-outbound`)** y envía mensajes a WhatsApp Cloud API:

* decodifica Pub/Sub push
* idempotencia por `pubsub_message_id` en Firestore (`outbound_events`)
* construye payload oficial de WhatsApp
* llama `POST /<PHONE_NUMBER_ID>/messages` (Graph API)
* decide retry:

  * 429 / 5xx → responde 500 (Pub/Sub reintenta)
  * 4xx → responde 200 (no reintentar infinito)

## 2) Flujo

Topic `wa-outbound` → subscription push → `wa-outbound-sender /pubsub` → Graph API WhatsApp → entrega al usuario

## 3) Endpoints

* `POST /pubsub` (recibe outbound)
* `GET /health`

## 4) Variables de entorno

| Variable               | Requerida | Ejemplo           | Descripción                 |
| ---------------------- | --------: | ----------------- | --------------------------- |
| `WA_TOKEN`             |         ✅ | `EAA...`          | Token de WhatsApp Cloud API |
| `WA_PHONE_NUMBER_ID`   |         ✅ | `9804...`         | Phone Number ID de Meta     |
| `WA_GRAPH_VERSION`     |         ❌ | `v24.0`           | versión Graph               |
| `COL_SENT`             |         ❌ | `outbound_events` | colección idempotencia      |
| `GOOGLE_CLOUD_PROJECT` |   runtime | auto              | Cloud Run lo inyecta        |

> **Crítico**: `WA_TOKEN` debe venir de **Secret Manager**, no hardcodeado.

## 5) Permisos (IAM)

Service Account del sender requiere:

* permisos Firestore para escribir en `COL_SENT`
* NO necesita Pub/Sub publisher (solo recibe push)
* NO necesita acceso extra salvo que uses Secret Manager en runtime (recomendado)

## 6) Payload esperado desde lead-processor

Ejemplo `text`:

```json
{
  "to": "51975682160",
  "type": "text",
  "text": {"body": "Hola..."},
  "trace": {"wamid": "inbound_wamid"}
}
```

Soporta también:

* `type: template` (para fuera de ventana 24h)

## 7) Deploy (Cloud Run)

```bash
gcloud run deploy wa-outbound-sender \
  --region us-central1 \
  --source . \
  --service-account sa-wa-outbound-sender@dataengineer-2727.iam.gserviceaccount.com
```

### Seguridad recomendada

Este servicio **NO debe ser público**.

* Pub/Sub push con **OIDC**
* Cloud Run sin `allow-unauthenticated`

## 8) Pruebas

### Salud

```bash
curl -i https://<RUN_URL>/health
```

### Simular Pub/Sub push

Esto enviará un texto (si tu `WA_TOKEN` está válido):

```bash
python - <<'PY'
import base64, json, requests, os
RUN_URL=os.environ.get("RUN_URL")
outbound={"to":"51900000000","type":"text","text":{"body":"Test desde pubsub simulado"}}
data=base64.b64encode(json.dumps(outbound).encode()).decode()
envelope={"message":{"data":data,"messageId":"test-123"},"subscription":"test"}
r=requests.post(f"{RUN_URL}/pubsub", json=envelope, timeout=20)
print(r.status_code, r.text)
PY
```

## 9) Logs y troubleshooting

### Logs

```bash
gcloud run services logs read wa-outbound-sender --region us-central1 --limit 300
```

### Logs clave

* `outbound_received` → llegó pubsub
* `duplicate_pubsub_ignored` → idempotencia ok
* `build_payload_failed` → error de formato (no reintenta)
* `wa_api_response` con `status`:

  * 200/201 → ok
  * 400 → payload inválido / plantilla / número
  * 401/403 → token inválido / permisos
  * 429 → rate limit (reintenta)
  * 5xx → error de Meta (reintenta)
* `wa_send_failed` → timeout/red (reintenta)
