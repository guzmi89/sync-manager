import requests


def send_telegram(
    message: str,
    config: dict | None = None,
    *,
    require_enabled: bool = True,
) -> tuple[bool, str]:
    cfg = config or {}
    enabled = bool(cfg.get("telegram_enabled"))
    token = (cfg.get("telegram_token") or "").strip()
    chat_id = (cfg.get("telegram_chat_id") or "").strip()

    if require_enabled and not enabled:
        return False, "Telegram está desactivado"
    if not token or not chat_id:
        return False, "Faltan bot token o chat ID"

    url = f"https://api.telegram.org/bot{token}/sendMessage"
    try:
        response = requests.post(
            url,
            data={"chat_id": chat_id, "parse_mode": "html", "text": message},
            timeout=10,
        )
    except requests.RequestException as exc:
        return False, f"Error de red: {exc}"

    if response.status_code >= 400:
        detail = response.text.strip()[:300] or f"HTTP {response.status_code}"
        return False, f"Telegram rechazó el mensaje: {detail}"

    return True, "Mensaje enviado"
