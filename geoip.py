"""
geoip.py — lookup IT-static minimale.

Fornisce solo:
  - lista di range IP italiani (da nirsoft.net, cache locale CSV)
  - check is_italian(ip) basato su bisect
  - sanity check sulla copertura (deve essere ~0.3-0.5% di IPv4)

Il sistema reward/punishment in rewards.py fa il vero lavoro adattivo
di identificare seedbox italiani via Q-score.
"""

import bisect
import struct
import time
import urllib.request
from pathlib import Path
from typing import Optional

from _log import log_info, log_error


GEOIP_URL = "https://www.nirsoft.net/countryip/it.csv"
GEOIP_CACHE_FILE = "italian_ips.csv"
GEOIP_MAX_AGE = 30 * 24 * 3600

# Sanity: range italiano legittimo non supera /8 = 16M IP
MAX_RANGE_SIZE = 1 << 24
# Sanity: copertura totale italiana attesa 0.3-0.5% di IPv4
SUSPICIOUS_COVERAGE_PCT = 5.0


class GeoIP:
    """Lookup IT-static su lista nirsoft con binary search."""

    def __init__(self):
        self._starts: list[int] = []
        self._ends: list[int] = []
        self.coverage_pct: float = 0.0

    @staticmethod
    def _ip_to_int(ip_str: str) -> Optional[int]:
        try:
            parts = ip_str.split(".")
            if len(parts) != 4:
                return None
            return struct.unpack(">I", bytes(int(p) for p in parts))[0]
        except (ValueError, struct.error):
            return None

    def is_italian(self, ip_str: str) -> bool:
        """True se ip_str è in un range IT-static."""
        n = self._ip_to_int(ip_str)
        if n is None or not self._starts:
            return False
        idx = bisect.bisect_right(self._starts, n)
        if idx == 0:
            return False
        return self._starts[idx - 1] <= n <= self._ends[idx - 1]

    def load_static(self) -> int:
        """Carica IT-static dal CSV con sanity check."""
        csv = self._fetch_csv()
        if not csv:
            log_error("⚠️  IT-static non disponibile — sistema procederà senza")
            return 0

        ranges = []
        skipped = 0
        for line in csv.split("\n"):
            line = line.strip()
            if not line:
                continue
            parts = line.split(",", 2)
            if len(parts) < 2:
                continue
            start = self._ip_to_int(parts[0])
            end = self._ip_to_int(parts[1])
            if start is None or end is None:
                skipped += 1
                continue
            if start > end or (end - start) > MAX_RANGE_SIZE:
                skipped += 1
                continue
            ranges.append((start, end))

        ranges.sort()
        self._starts = [r[0] for r in ranges]
        self._ends = [r[1] for r in ranges]

        total = sum(e - s + 1 for s, e in zip(self._starts, self._ends))
        self.coverage_pct = total / (1 << 32) * 100

        if skipped > 0:
            log_error(f"⚠️  IT-static: {skipped} range scartati (overflow/invalidi)")

        if self.coverage_pct > SUSPICIOUS_COVERAGE_PCT:
            log_error(f"🚨 IT-static: copertura {self.coverage_pct:.1f}% sospetta!")
            log_error(f"   Cancella {GEOIP_CACHE_FILE} e riavvia per riscaricare.")
        else:
            log_info(f"   IT-static: {len(ranges)} range, copertura {self.coverage_pct:.3f}% IPv4")

        return len(ranges)

    def _fetch_csv(self) -> Optional[str]:
        cache = Path(GEOIP_CACHE_FILE)
        if cache.exists():
            age = time.time() - cache.stat().st_mtime
            if age < GEOIP_MAX_AGE:
                data = cache.read_bytes()
                if len(data) > 1000:
                    return data.decode("utf-8", errors="replace")

        log_info(f"📥 Scarico la lista IP italiani da {GEOIP_URL}")
        try:
            req = urllib.request.Request(
                GEOIP_URL,
                headers={"User-Agent": "Mozilla/5.0 dht-crawler-py/1.0"},
            )
            with urllib.request.urlopen(req, timeout=30) as resp:
                if resp.status != 200:
                    return None
                data = resp.read()
            if len(data) < 1000:
                return None
            cache.write_bytes(data)
            return data.decode("utf-8", errors="replace")
        except Exception as e:
            log_error(f"⚠️  Download fallito: {e}")
            if cache.exists():
                return cache.read_bytes().decode("utf-8", errors="replace")
            return None

    def stats(self) -> dict:
        return {
            "geoip_size": len(self._starts),
            "geoip_coverage_pct": round(self.coverage_pct, 3),
        }
