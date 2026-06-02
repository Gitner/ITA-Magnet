"""
_log.py — helper di logging condiviso, leggero.

Centralizza il livello di log letto da:
  1. variabile d'ambiente LOG_LEVEL (errors|quiet|normal)
  2. fallback: SILENT=1 → errors, QUIET=1 → quiet
  3. default: normal

Tre funzioni:
  log_info(msg)   visibile solo in 'normal'
  log_event(msg)  visibile in 'normal' e 'quiet'
  log_error(msg)  sempre visibile

Tutti i moduli (crawler, geoip, dht_node, sampler) usano queste funzioni
così il flag/--silent del crawler e LOG_LEVEL del service hanno effetto
uniforme su TUTTO l'output, non solo sui messaggi del crawler.

Il livello è risolto una volta all'import; per cambiarlo a runtime usare
set_level().
"""

import os

_LEVELS = ("normal", "quiet", "errors")


def _resolve_initial() -> str:
    lvl = os.environ.get("LOG_LEVEL", "").strip().lower()
    if lvl in _LEVELS:
        return lvl
    if os.environ.get("SILENT") == "1":
        return "errors"
    if os.environ.get("QUIET") == "1":
        return "quiet"
    return "normal"


_level = _resolve_initial()


def set_level(level: str) -> None:
    """Imposta il livello a runtime (chiamato dal crawler dopo il parse args)."""
    global _level
    if level in _LEVELS:
        _level = level


def get_level() -> str:
    return _level


def log_info(msg: str) -> None:
    if _level == "normal":
        print(msg)


def log_event(msg: str) -> None:
    if _level in ("normal", "quiet"):
        print(msg)


def log_error(msg: str) -> None:
    print(msg)
