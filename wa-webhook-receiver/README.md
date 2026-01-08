
# README — `wa-webhook-receiver`

## 1) ¿Qué hace?

Servicio Cloud Run que **recibe Webhooks de WhatsApp Cloud API (Meta)**:

* `GET /webhook` → verificación inicial (hub.challenge)
* `POST /webhook` → eventos (mensajes, estados, etc.)
* Valida firma **opcional** (`X-Hub-Signature-256`) con `APP_SECRET`
* Publica el evento **raw** en Pub/Sub (topic `wa-events` por defecto)
* Responde 200 **rápido** (sin lógica pesada) para evitar timeouts

## 2) Flujo

WhatsApp Cloud API → `wa-webhook-receiver` → Pub/Sub Topic `wa-events` → push subscription → `lead-processor`

## 3) Endpoints

* `GET /webhook` (Meta verify)
* `POST /webhook` (recepción eventos)
* `GET /healthz` (healthcheck)

## 4) Variables de entorno

| Variable               |      Requerida | Ejemplo             | Descripción                                                 |
| ---------------------- | -------------: | ------------------- | ----------------------------------------------------------- |
| `TU_VERIFY_TOKEN`      |              ✅ | `my-verify-token`   | Token que debe coincidir con el que configuras en Meta      |
| `PUBSUB_TOPIC`         |              ✅ | `wa-events`         | Topic donde se encolan eventos                              |
| `APP_SECRET`           | ⚠️ recomendado | `xxxxx`             | App Secret de Meta para validar firma (si vacío, no valida) |
| `GOOGLE_CLOUD_PROJECT` |        runtime | `dataengineer-2727` | Cloud Run lo inyecta                                        |

> Recomendación: `TU_VERIFY_TOKEN` y `APP_SECRET` **en Secret Manager**, no hardcodeados.

## 5) Permisos (IAM)

El Service Account del servicio (`sa-wa-webhook-receiver@...`) necesita:

* `roles/pubsub.publisher` sobre el topic `wa-events`

## 6) Deploy (Cloud Run)

Ejemplo:

```bash
gcloud run deploy wa-webhook-receiver \
  --region us-central1 \
  --source . \
  --service-account sa-wa-webhook-receiver@dataengineer-2727.iam.gserviceaccount.com \
  --allow-unauthenticated \
  --set-env-vars PUBSUB_TOPIC=wa-events
```

### Seguridad recomendada

Este servicio **debe ser público** (Meta le pega desde Internet), pero:

* habilita firma con `APP_SECRET`
* logs estructurados
* rate limiting (si lo agregas)
* alertas por 403/500

## 7) Configuración en Meta (WhatsApp Cloud API)

En “Webhooks”:

* Callback URL: `https://<tu-run-url>/webhook`
* Verify token: el valor exacto de `TU_VERIFY_TOKEN`

## 8) Pruebas rápidas

### Ver rutas

```bash
curl -i https://<RUN_URL>/healthz
```

### Simular POST (sin firma)

```bash
curl -i -X POST https://<RUN_URL>/webhook \
  -H "Content-Type: application/json" \
  -d '{"test":"event"}'
```

> Si `APP_SECRET` está seteado, esta prueba fallará por firma. Para probar con firma, necesitas generar el header `X-Hub-Signature-256`.

## 9) Logs y troubleshooting

### Ver logs

```bash
gcloud run services logs read wa-webhook-receiver --region us-central1 --limit 200
```

### Errores comunes

* **403 Verification failed**: `TU_VERIFY_TOKEN` no coincide con Meta
* **403 Invalid signature**: `APP_SECRET` incorrecto o Meta no está enviando firma
* **500 Queue error**: falta permiso para publicar en Pub/Sub o topic no existe

---
