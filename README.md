# Sync-Manager

Panel para gestionar **varias sincronizaciones entre carpetas rclone (A / B)** con copia archivo a archivo, historial detallado y control de cuotas.

- API + UI (FastAPI + Jinja/Tailwind)
- Worker con cola de ejecuciones
- Scheduler por sincronización
- PostgreSQL + Docker Compose / Portainer

## Modos por sincronización

| Modo | Comportamiento |
|---|---|
| **Sync** | Deja el destino igual que el origen (nombre + tamaño). Opción **invertir** (A←B). |
| **Fusión** | Copia a A lo que está en B y no en A. |
| **Fusión + limpiar B** | Tras fusionar, solo borra en B si un listado fresco de A y un chequeo en vivo confirman el mismo path y tamaño. Sin verificación, no borra. |

La copia usa `rclone copyto` de **1 en 1** (`--transfers=1 --checkers=1`, `--size-only`) con sleep configurable y backoff ante 429.

## Puertos (coexistencia)

Pensado para convivir con Copy Novedades en la misma máquina:

| Servicio | Host |
|---|---|
| API / UI | `8100` |
| Postgres | `5433` |

## Requisitos

- Docker + Docker Compose (o Portainer)
- `rclone` configurado en el host (carpeta con `rclone.conf`)

## Publicación automática (Docker Hub)

El workflow [`.github/workflows/docker-publish.yml`](.github/workflows/docker-publish.yml) construye y publica `DOCKERHUB_USERNAME/sync-manager` en cada push a `main`/`master` y en tags `v*.*.*`.

En el repo de GitHub → **Settings → Secrets and variables → Actions**, crea:

| Secret | Valor |
|---|---|
| `DOCKERHUB_USERNAME` | tu usuario de Docker Hub (p. ej. `guzmi`) |
| `DOCKERHUB_TOKEN` | Access Token de Docker Hub (no la password de la cuenta) |

Tras el primer push correcto la imagen quedará como `guzmi/sync-manager:latest` (si ese es tu usuario).

## Despliegue

1. Edita en [`docker-compose.yml`](docker-compose.yml) al menos:

- `ADMIN_USERNAME` / `ADMIN_PASSWORD`
- `SESSION_SECRET_KEY`
- `SCHEDULER_TOKEN`
- `POSTGRES_PASSWORD` + `DATABASE_URL` si cambias la password
- Volumen rclone en `api` y `worker`

```yaml
- /root/.config/rclone:/root/.config/rclone
```

2. Despliega:

```bash
docker compose up -d --build
```

3. Entra en `http://localhost:8100/login`, crea sincronizaciones en el dashboard y configura Telegram/rclone en **Configuración**.

4. Verifica:

```bash
docker compose ps
curl http://localhost:8100/health
```

## Servicios

- `api`: UI + REST en `http://localhost:8100`
- `worker`: procesa la cola
- `scheduler`: encola syncs con programación activa
- `db`: PostgreSQL (`5433` en host)

## UI

- `/` dashboard de syncs + live
- `/syncs/new` / `/syncs/{id}/edit` formularios
- `/runs` y `/runs/{id}` historial / log de archivos
- `/files-history` log diario
- `/settings` Telegram, tunables rclone, tema

## Notas de seguridad

- Cambia los secretos por defecto del `docker-compose.yml` antes de producción.
- No subir `rclone.conf` ni tokens Telegram al repositorio.
- Restringir acceso al puerto `8100` fuera de red privada.
