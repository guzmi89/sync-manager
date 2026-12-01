import time

import requests

from app.core.config import settings


def wait_for_api(timeout_seconds: int = 180) -> None:
    """Espera a que la API responda /health (schema ya inicializado)."""
    deadline = time.time() + timeout_seconds
    url = f"{settings.api_base_url.rstrip('/')}/health"
    while time.time() < deadline:
        try:
            response = requests.get(url, timeout=3)
            if response.status_code == 200:
                return
        except requests.RequestException:
            pass
        time.sleep(2)
    raise RuntimeError(f"API no disponible en {url} tras {timeout_seconds}s")
