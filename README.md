
## README “raíz” (mini) — Cómo correr todo (opcional recomendado)

### Servicios Cloud Run

* `wa-webhook-receiver` (público, recibe Meta)
* `lead-processor` (privado, recibe Pub/Sub push)
* `wa-outbound-sender` (privado, recibe Pub/Sub push)

### Pub/Sub recomendado

* Topic: `wa-events`

  * Subscription push → endpoint: `lead-processor /pubsub` (con OIDC)
* Topic: `wa-outbound`

  * Subscription push → endpoint: `wa-outbound-sender /pubsub` (con OIDC)

### Orden de verificación end-to-end

1. WhatsApp → `wa-webhook-receiver`: debe loguear `event_enqueued`
2. `lead-processor`: `wa_extracted`, `conv_state`, `outbound_enqueued`
3. `wa-outbound-sender`: `wa_api_response status=2xx`

---