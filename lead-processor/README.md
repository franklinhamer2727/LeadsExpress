A continuación te dejo **3 README técnicos** (uno por servicio) listos para pegar en tu repo, con: propósito, flujo, variables de entorno, endpoints, deploy, pruebas, troubleshooting y seguridad.

---

# README — `lead-processor`

## 1) ¿Qué hace?

Servicio Cloud Run que recibe **push de Pub/Sub (`wa-events`)** y maneja:

* extracción del mensaje WhatsApp (from/wamid/text)
* idempotencia por `wamid` en Firestore (`events`)
* estado conversacional por teléfono en Firestore (`conversations`)
* lead management en Firestore (`leads`)
* publica la respuesta en Pub/Sub topic `wa-outbound`

## 2) Flujo

`wa-events` (topic) → subscription push → `POST /pubsub` (lead-processor) → Firestore + lógica conversacional → topic `wa-outbound`

## 3) Endpoints

* `POST /pubsub` (recibe Pub/Sub push)
* `GET /routes` (debug de rutas)
* `GET /health`

## 4) Colecciones Firestore

| Colección       | Documento | Propósito                                       |
| --------------- | --------- | ----------------------------------------------- |
| `events`        | `wamid`   | idempotencia inbound                            |
| `conversations` | `phone`   | estado `START / ASK_NAME / ASK_INTEREST / DONE` |
| `leads`         | `phone`   | datos lead + stage/interest                     |

## 5) Variables de entorno

| Variable               | Requerida | Default         | Descripción                             |
| ---------------------- | --------: | --------------- | --------------------------------------- |
| `TOPIC_OUTBOUND`       |         ✅ | `wa-outbound`   | Topic para enviar mensajes hacia sender |
| `COL_LEADS`            |         ❌ | `leads`         | nombre colección leads                  |
| `COL_EVENTS`           |         ❌ | `events`        | nombre colección eventos                |
| `COL_CONV`             |         ❌ | `conversations` | nombre colección conversaciones         |
| `GOOGLE_CLOUD_PROJECT` |   runtime | auto            | Cloud Run lo inyecta                    |

## 6) Permisos (IAM)

Service Account del `lead-processor` (`sa-lead-processor@...`) requiere:

* `roles/pubsub.publisher` en topic `wa-outbound`
* permisos Firestore:

  * típico: `roles/datastore.user` (Firestore Native)
  * o mínimo equivalente según tu política

## 7) Lógica conversacional (MVP)

Estados:

* `START` → pide nombre → set `ASK_NAME`
* `ASK_NAME`:

  * si nombre válido → muestra menú → set `ASK_INTEREST`
  * si no → pide nombre otra vez
* `ASK_INTEREST`:

  * si “1/2/3” → guarda interés y set `DONE`
  * si texto libre → guarda `interest_raw` y set `DONE`
* Reset global:

  * si escribe `hola/buenas/...` en cualquier estado → vuelve a `START`

## 8) Deploy (Cloud Run)

```bash
gcloud run deploy lead-processor \
  --region us-central1 \
  --source . \
  --service-account sa-lead-processor@dataengineer-2727.iam.gserviceaccount.com \
  --set-env-vars TOPIC_OUTBOUND=wa-outbound
```

### Seguridad recomendada

Este servicio **NO debería ser público**.

* Pub/Sub push → usar **OIDC** (push-auth-service-account)
* Cloud Run → quitar `allUsers run.invoker`

## 9) Pruebas

### Probar endpoint /health

```bash
curl -i https://<RUN_URL>/health
```

### Probar /pubsub (simulación Pub/Sub push)

Ejemplo (payload muy simplificado; solo para validar que responde 200):

```bash
curl -i -X POST https://<RUN_URL>/pubsub \
  -H "Content-Type: application/json" \
  -d '{"message":{"data":"eyJ0ZXN0IjoiZXZlbnQifQ=="},"subscription":"test"}'
```

> En la práctica, lo correcto es probar end-to-end escribiendo por WhatsApp.

## 10) Logs y troubleshooting

### Logs

```bash
gcloud run services logs read lead-processor --region us-central1 --limit 300
```

### Mensajes de log clave

* `event_received` → llegó el evento
* `wa_extracted` → parse correcto WhatsApp
* `duplicate_ignored` → idempotencia ok
* `conv_state` → estado actual
* `outbound_enqueued` → publish a wa-outbound ok
* `pubsub_publish_failed` → error publicando (revisar env/iam/topic)


---
