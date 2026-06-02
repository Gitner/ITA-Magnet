"""
crawler.py — DHT crawler ITA. Orchestrator. (release 1.0)

Architettura RL a 5 popolazioni separate:
  - dht_nodes:   nodi DHT (rispondenti BEP51/get_peers/find_node)
                 CARTELLI INDICATORI: non hanno i torrent ma sanno dove
  - seed_peers:  peer BT (rispondenti BEP9)
                 DESTINAZIONI: hanno fisicamente i torrent
  - hashes:      infohash dei torrent
  - subnets:     /24 dei seed peers (seedbox/provider detection)
  - dht_subnets: /24 dei nodi DHT

Flusso operativo:
  1. BEP5 announce_peer → peer annuncia un hash → resolve queue
  2. BEP51 sample da nodo X → memorizza X come origine, get_peers verso
     N top DHT nodes per ogni hash rivelato
  3. on_values → i peer reali entrano in resolve queue (qui troviamo i seed)
  4. BEP9 fetch metadata → reward cascade su success, special su ITA

Loop di supporto:
  - seed_follow: get_peers verso i producer ITA noti su hash ITA noti
  - meta_supervisor: misura i rate aggregati e scala workers/batch per
    massimizzare il throughput entro i limiti delle risorse

CLI: python crawler.py [--quiet] [--db PATH] [--fast-workers N]
"""

import argparse
import asyncio
import os
import re
import signal
import sys
import time
from collections import defaultdict
from typing import Optional

import aiosqlite

import bep9_fetch
import dht_node
import geoip
import rewards
import sampler
import web_server
import _log


# ── Config ─────────────────────────────────────────────────────────────────────


class Config:
    def __init__(self):
        self.dht_ports: list[int] = [7881, 7882, 7883, 7884, 7885]
        self.web_port: int = 8080
        self.web_enabled: bool = True
        self.db_path: str = "ita_magnets.db"
        self.fast_workers: int = 300
        self.bootstrap_interval: int = 600
        self.log_level: str = "normal"   # normal | quiet | errors

    @classmethod
    def from_args(cls) -> "Config":
        cfg = cls()
        p = argparse.ArgumentParser(
            description="DHT crawler ITA",
            formatter_class=argparse.ArgumentDefaultsHelpFormatter,
        )
        p.add_argument("--dht-ports", type=str,
            default=os.environ.get("DHT_PORTS", "7881,7882,7883,7884,7885"))
        p.add_argument("--web-port", type=int,
            default=int(os.environ.get("WEB_PORT", "8080")))
        p.add_argument("--no-web", action="store_true",
            default=os.environ.get("NO_WEB") == "1")
        p.add_argument("--db", type=str,
            default=os.environ.get("DB_PATH", "ita_magnets.db"))
        p.add_argument("--fast-workers", type=int,
            default=int(os.environ.get("FAST_WORKERS", "300")))
        p.add_argument("--quiet", action="store_true",
            default=os.environ.get("QUIET") == "1",
            help="Logga ITA trovati, eventi operativi ed errori (no info avvio)")
        p.add_argument("--silent", action="store_true",
            default=os.environ.get("SILENT") == "1",
            help="Daemon mode: logga SOLO errori critici")
        p.add_argument("--log-level", type=str, default=os.environ.get("LOG_LEVEL", ""),
            choices=["", "normal", "quiet", "errors"],
            help="Livello esplicito (sovrascrive --quiet/--silent)")
        a = p.parse_args()
        cfg.dht_ports = [int(x.strip()) for x in a.dht_ports.split(",") if x.strip()]
        cfg.web_port = a.web_port
        cfg.web_enabled = not a.no_web
        cfg.db_path = a.db
        cfg.fast_workers = a.fast_workers
        # Risoluzione livello log: --log-level > --silent > --quiet > normal
        if a.log_level:
            cfg.log_level = a.log_level
        elif a.silent:
            cfg.log_level = "errors"
        elif a.quiet:
            cfg.log_level = "quiet"
        else:
            cfg.log_level = "normal"
        return cfg


# ── Database ───────────────────────────────────────────────────────────────────

SCHEMA = """
CREATE TABLE IF NOT EXISTS magnets (
    id     INTEGER PRIMARY KEY AUTOINCREMENT,
    name   TEXT    NOT NULL,
    hash   TEXT    UNIQUE NOT NULL,
    magnet TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_magnets_name ON magnets(name);
"""


async def init_db(path: str) -> aiosqlite.Connection:
    db = await aiosqlite.connect(path, timeout=30)
    await db.execute("PRAGMA journal_mode=WAL")
    await db.execute("PRAGMA busy_timeout=10000")
    await db.execute("PRAGMA synchronous=NORMAL")
    for stmt in SCHEMA.strip().split(";"):
        s = stmt.strip()
        if s:
            await db.execute(s)
    await db.commit()
    return db


# ── Costanti ───────────────────────────────────────────────────────────────────

RE_ITA = re.compile(r"\b(?:ITA|ITALIAN|ITALIANO)\b", re.IGNORECASE)

# Filtro: scartiamo solo IP molto puniti (e mai i producer ITA)
HARD_REJECT_Q = -25.0

# Quanti DHT nodes interrogare con get_peers ad ogni sample BEP51
GET_PEERS_FANOUT = 8

# BEP9 timeout: peer NAT/lenti richiedono 3-5s. Sotto 3s si perdono peer onesti.
BEP9_DIAL_TIMEOUT = 3.0
BEP9_FETCH_TIMEOUT_DEFAULT = 4.0
BEP9_FETCH_TIMEOUT_MIN = 3.0
BEP9_FETCH_TIMEOUT_MAX = 6.0

# Seed follow: ogni N secondi get_peers verso i producer ITA noti
SEED_FOLLOW_EVERY = 300

# ── Meta-supervisor ──────────────────────────────────────────────────────────
# Misura i rate aggregati e scala le risorse per massimizzare il throughput.
META_TICK_SEC          = 60
META_WARMUP_WINDOWS    = 5       # primi 5 min: solo raccolta dati
META_HISTORY_WINDOWS   = 20
META_PANIC_RATIO       = 0.60    # < 60% del p75 → panic
META_PROBING_RATIO     = 0.85    # < 85% → probing
META_RECOVER_RATIO     = 0.95
META_TOP_SATURATION    = 0.90    # frontier top > 90% → forza refresh
META_PANIC_MAX_DURATION = 600    # panic > 10 min → plateau
META_TREND_WINDOW       = 5
META_DUPLICATION_HIGH   = 0.85

# Manopole hard scalabili
WORKERS_MIN  = 200
WORKERS_MAX  = 1500
WORKERS_STEP = 100

# Sensori di saturazione risorse
SATURATION_RAM_PCT   = 0.65
SATURATION_QUEUE_PCT = 0.80
SATURATION_CPU_TEMP  = 70.0
HEADROOM_RAM_PCT     = 0.40
HEADROOM_QUEUE_PCT   = 0.30


# ── Crawler ────────────────────────────────────────────────────────────────────


class Crawler:
    def __init__(self, cfg: Config):
        self.cfg = cfg
        self.start_time = time.time()
        self.log_level = cfg.log_level
        # Allinea l'helper di log condiviso (usato da geoip/dht_node/sampler)
        # così il livello vale per TUTTO l'output, anche da --silent/--quiet.
        _log.set_level(cfg.log_level)

        self.geoip = geoip.GeoIP()
        self.rewards = rewards.RewardSystem()
        self.frontier: Optional[sampler.NodeFrontier] = None
        self.db: Optional[aiosqlite.Connection] = None

        self.counters = {
            "discovered": 0,
            "fast_tried": 0,
            "fast_ok": 0,
            "timeouts": 0,
            "dupes": 0,
            "ita_saved": 0,
            "tasks": 0,
            "sample_received": 0,
            "get_peers_sent": 0,
            "values_received": 0,
            "queue_full": 0,
            "rejected_q_negative": 0,
            "italian_seed_attempts": 0,
            "italian_seed_ita": 0,
            "seed_follow_runs": 0,
            "meta_panic_triggers": 0,
            "meta_recoveries": 0,
            "meta_probing_triggers": 0,
            "meta_plateau_accepted": 0,
            "meta_purge_forced": 0,
        }

        # Dedup + tracking
        self._seen: dict[str, float] = {}
        self._hash_dht_origin: dict[str, tuple[str, int]] = {}
        self._hash_dht_helpers: dict[str, list[tuple[str, int, float]]] = defaultdict(list)
        self._known_ita_hashes: list[bytes] = []

        # Code e worker
        self._resolve_queue: Optional[asyncio.PriorityQueue] = None
        self._worker_tasks: list = []

        # Parametri hard scalabili dal supervisor
        self.current_workers: int = cfg.fast_workers
        self.current_bep9_timeout: float = BEP9_FETCH_TIMEOUT_DEFAULT

        # Stato meta-supervisor
        self.meta_state = "normal"   # normal | probing | panic | plateau
        self.meta_history: list[dict] = []
        self.meta_best_rates: dict = {
            "discovered_per_sec": 0.0,
            "fast_ok_per_sec":    0.0,
            "ita_per_hour":       0.0,
            "values_efficiency":  0.0,
            "resolve_efficiency": 0.0,
            "novelty_ratio":      0.0,
        }
        self.meta_panic_started: float = 0.0
        self.sensors: dict = {
            "ram_used_pct": 0.0, "ram_mb": 0.0, "queue_pct": 0.0,
            "queue_size": 0, "cpu_temp": 0.0, "worker_pool": cfg.fast_workers,
            "saturated": False, "has_headroom": True,
        }

        self._total_ram_mb: int = 0
        self._dht_protocols: list = []
        self._dht_transports: list = []

    def _log(self, msg: str, level: str = "info"):
        """
        Delega all'helper condiviso (_log.py). Livelli:
          info  → visibile solo in 'normal'
          event → visibile in 'normal'/'quiet'
          error → sempre visibile
        """
        if level == "error":
            _log.log_error(msg)
        elif level == "event":
            _log.log_event(msg)
        else:
            _log.log_info(msg)

    # ── DHT callbacks ──────────────────────────────────────────────────────────

    def on_announce(self, info_hash: bytes, ip: str, port: int):
        """Un peer annuncia un torrent: è un potenziale SEED (porta BT)."""
        if info_hash == b"\x00" * 20:
            return
        hash_hex = info_hash.hex()
        self.counters["discovered"] += 1

        if hash_hex in self._seen:
            self.counters["dupes"] += 1
            return
        self._seen[hash_hex] = time.time()

        seed_score = self.rewards.seed_score(ip, port)
        is_producer = (
            self.rewards.is_ita_producer_seed(ip, port)
            or self.rewards.is_ita_producer_subnet(ip)
        )
        if not is_producer and seed_score < HARD_REJECT_Q:
            self.counters["rejected_q_negative"] += 1
            return

        is_italian = self.geoip.is_italian(ip)
        if is_italian:
            self.counters["italian_seed_attempts"] += 1

        ita_bonus = 100 if is_italian else 0
        producer_bonus = 200 if is_producer else 0
        priority = -(seed_score + ita_bonus + producer_bonus)
        self._enqueue_resolve(priority, info_hash, hash_hex, ip, port, None)

    def on_get_peers(self, info_hash: bytes, ip: str, port: int):
        """Un client cerca un hash: probabilmente sa dove trovarlo."""
        self.on_announce(info_hash, ip, port)

    def on_sample(self, infohashes: list[bytes], ip: str, port: int):
        """
        BEP51: un nodo DHT ci manda N hash recenti.
        Il mittente è un INDICATORE, non un seed: facciamo get_peers verso
        i top DHT nodes per scoprire i veri peer (che arriveranno in on_values).
        """
        self.counters["sample_received"] += len(infohashes)
        self.rewards.reward_sample_returned(ip, port, len(infohashes))
        self.frontier.samples_received += len(infohashes)

        all_dht = [k for k in self.frontier.nodes.keys() if k != (ip, port)]
        targets = self.rewards.select_dht_nodes_for_query(GET_PEERS_FANOUT, all_dht)
        if (ip, port) not in targets:
            targets.append((ip, port))
        if not targets or not self._dht_protocols:
            return

        proto = self._dht_protocols[0]
        now = time.time()
        for ih in infohashes:
            if ih == b"\x00" * 20:
                continue
            hash_hex = ih.hex()
            if hash_hex in self._seen:
                continue
            self._hash_dht_origin[hash_hex] = (ip, port)
            self._seen[hash_hex] = now
            self.counters["discovered"] += 1
            for t_ip, t_port in targets:
                proto.send_get_peers((t_ip, t_port), ih)
                self.counters["get_peers_sent"] += 1

    def on_values(self, info_hash: bytes, peers: list[tuple[str, int]],
                  sender_ip: str, sender_port: int):
        """
        get_peers ha trovato peer reali. Questi sono i veri seed: li
        accodiamo per BEP9. Premiamo il sender DHT che ce li ha indicati.
        """
        if not peers:
            return
        hash_hex = info_hash.hex()
        self.counters["values_received"] += len(peers)
        self.rewards.reward_values_returned(sender_ip, sender_port, len(peers))

        # Traccia gli helper per cascade reward se l'hash diventa ITA
        helpers = self._hash_dht_helpers[hash_hex]
        helpers.append((sender_ip, sender_port, time.time()))
        if len(helpers) > 10:
            self._hash_dht_helpers[hash_hex] = helpers[-10:]

        dht_origin = self._hash_dht_origin.get(hash_hex)
        for peer_ip, peer_port in peers:
            seed_score = self.rewards.seed_score(peer_ip, peer_port)
            is_producer = (
                self.rewards.is_ita_producer_seed(peer_ip, peer_port)
                or self.rewards.is_ita_producer_subnet(peer_ip)
            )
            if not is_producer and seed_score < HARD_REJECT_Q:
                self.counters["rejected_q_negative"] += 1
                continue

            is_italian = self.geoip.is_italian(peer_ip)
            if is_italian:
                self.counters["italian_seed_attempts"] += 1

            ita_bonus = 100 if is_italian else 0
            producer_bonus = 200 if is_producer else 0
            hash_bonus = max(0, self.rewards.hash_q(hash_hex))
            priority = -(seed_score + ita_bonus + producer_bonus + hash_bonus)
            self._enqueue_resolve(
                priority, info_hash, hash_hex, peer_ip, peer_port, dht_origin
            )

    def on_nodes(self, nodes: list[tuple[bytes, str, int]]):
        for nid, ip, port in nodes:
            self.frontier.add_node(nid, ip, port)
            self.rewards.dht_nodes.update(
                self.rewards._key(ip, port), rewards.DHTN_R_NODES
            )

    # ── Resolve queue ──────────────────────────────────────────────────────────

    def _enqueue_resolve(self, priority: float, info_hash: bytes,
                         hash_hex: str, ip: str, port: int,
                         dht_origin: Optional[tuple[str, int]]):
        if self._resolve_queue is None:
            return
        try:
            self._resolve_queue.put_nowait(
                (priority, time.time(), info_hash, hash_hex, ip, port, dht_origin)
            )
        except asyncio.QueueFull:
            self.counters["queue_full"] += 1
            self._seen.pop(hash_hex, None)

    async def _resolver_worker(self, worker_id: int):
        assert self._resolve_queue is not None
        while True:
            try:
                item = await self._resolve_queue.get()
            except asyncio.CancelledError:
                return
            _prio, _ts, info_hash, hash_hex, ip, port, dht_origin = item

            self.counters["fast_tried"] += 1
            t0 = time.time()
            name = await bep9_fetch.fetch_metadata_name(
                info_hash, ip, port,
                dial_timeout=BEP9_DIAL_TIMEOUT,
                fetch_timeout=self.current_bep9_timeout,
            )
            elapsed_ms = int((time.time() - t0) * 1000)

            if name is None:
                self.counters["timeouts"] += 1
                self.rewards.punish_seed_timeout(ip, port, hash_hex)
                self._seen.pop(hash_hex, None)
                continue

            self.counters["fast_ok"] += 1
            is_ita = bool(RE_ITA.search(name))
            italian_ip = self.geoip.is_italian(ip)

            if is_ita:
                self.rewards.reward_seed_ita(ip, port, hash_hex, dht_origin)
                # Cascade ai DHT nodes che hanno fornito values per questo hash
                for h_ip, h_port, _t in self._hash_dht_helpers.get(hash_hex, [])[-5:]:
                    if (h_ip, h_port) != dht_origin:
                        self.rewards.dht_nodes.update(
                            self.rewards._key(h_ip, h_port),
                            rewards.DHTN_R_ITA_INDIRECT * 0.5,
                        )
                if italian_ip:
                    self.counters["italian_seed_ita"] += 1
                self._known_ita_hashes.append(info_hash)
                if len(self._known_ita_hashes) > 200:
                    self._known_ita_hashes = self._known_ita_hashes[-200:]
                self._trigger_swarm_discovery(info_hash)
            else:
                self.rewards.reward_seed_resolved(ip, port, hash_hex, elapsed_ms, dht_origin)

            self._hash_dht_origin.pop(hash_hex, None)
            self._hash_dht_helpers.pop(hash_hex, None)

            if is_ita:
                await self._save_ita(name, hash_hex)

    def _trigger_swarm_discovery(self, info_hash: bytes):
        """Appena trovato un ITA, get_peers verso top DHT per amplificare."""
        if not self._dht_protocols or not self.frontier:
            return
        proto = self._dht_protocols[0]
        targets = self.rewards.select_dht_nodes_for_query(
            30, list(self.frontier.nodes.keys())
        )
        for addr in targets:
            proto.send_get_peers(addr, info_hash)
            self.counters["get_peers_sent"] += 1

    async def _save_ita(self, name: str, hash_hex: str):
        magnet = f"magnet:?xt=urn:btih:{hash_hex}&dn={name}"
        for attempt in range(5):
            try:
                cur = await self.db.execute(
                    "INSERT OR IGNORE INTO magnets(name, hash, magnet) VALUES (?, ?, ?)",
                    (name, hash_hex, magnet),
                )
                await self.db.commit()
                if cur.rowcount > 0:
                    self.counters["ita_saved"] += 1
                    if self.log_level != "errors":
                        print(f"✨ [ITA] {name}")
                return
            except aiosqlite.OperationalError:
                await asyncio.sleep(0.1 * (attempt + 1))

    # ── Loop di manutenzione ─────────────────────────────────────────────────

    async def _cleanup_loop(self):
        while True:
            await asyncio.sleep(1800)
            now = time.time()
            cutoff = now - 7200
            for k in list(self._seen.keys()):
                if self._seen[k] < cutoff:
                    del self._seen[k]
            if len(self._hash_dht_origin) > 30000:
                import random
                for k in random.sample(list(self._hash_dht_origin.keys()),
                                       len(self._hash_dht_origin) // 2):
                    self._hash_dht_origin.pop(k, None)
                    self._hash_dht_helpers.pop(k, None)
            self.rewards.cleanup_all()

    async def _capacity_loop(self):
        await asyncio.sleep(120)
        while True:
            try:
                self.frontier.adjust_capacity(
                    web_server.read_rss_mb(), self._total_ram_mb
                )
            except Exception as e:
                self._log(f"⚠️  Capacity loop error: {e}", level="error")
            await asyncio.sleep(120)

    async def _seed_follow_loop(self):
        """
        Trackerless seed search: get_peers verso i producer ITA noti usando
        hash ITA noti come target, per scoprire altri peer dello stesso swarm.
        """
        await asyncio.sleep(120)
        while True:
            try:
                if self._known_ita_hashes and self._dht_protocols:
                    producers = list(self.rewards._ita_producers_seed)
                    if producers:
                        import random as rnd
                        proto = self._dht_protocols[0]
                        hash_sample = rnd.sample(
                            self._known_ita_hashes,
                            min(5, len(self._known_ita_hashes))
                        )
                        prod_sample = rnd.sample(producers, min(30, len(producers)))
                        for info_hash in hash_sample:
                            for prod_key in prod_sample:
                                try:
                                    ip, ps = prod_key.rsplit(":", 1)
                                    proto.send_get_peers((ip, int(ps)), info_hash)
                                    self.counters["get_peers_sent"] += 1
                                except (ValueError, OSError):
                                    continue
                                await asyncio.sleep(0.005)
                        self.counters["seed_follow_runs"] += 1
            except Exception as e:
                self._log(f"⚠️  Seed follow error: {e}", level="error")
            await asyncio.sleep(SEED_FOLLOW_EVERY)

    # ── Meta-supervisor ──────────────────────────────────────────────────────

    async def _meta_supervisor_loop(self):
        """
        Misura i rate aggregati ogni 60s e scala workers/batch per
        massimizzare il throughput entro i limiti delle risorse.

        Sette dimensioni misurate:
          throughput:  discovered/s, fast_ok/s, ita/h
          efficienza:  values_eff, resolve_eff, novelty_ratio
          ROI:         ita_per_mquery

        Baseline robusta = 75° percentile (non il picco, irraggiungibile).
        State machine: normal | probing | panic | plateau.
        """
        await asyncio.sleep(120)
        prev = None
        while True:
            try:
                snap = self._measure_snapshot()
                if prev is not None:
                    rates = self._compute_rates(snap, prev)
                    self.meta_history.append(rates)
                    if len(self.meta_history) > META_HISTORY_WINDOWS:
                        self.meta_history = self.meta_history[-META_HISTORY_WINDOWS:]
                    if len(self.meta_history) >= META_WARMUP_WINDOWS:
                        for k in self.meta_best_rates:
                            vals = sorted(h.get(k, 0) for h in self.meta_history)
                            p75 = vals[min(int(len(vals) * 0.75), len(vals) - 1)]
                            if p75 > self.meta_best_rates[k]:
                                self.meta_best_rates[k] = p75
                        self._sense_resources()
                        await self._judge(rates)
                prev = snap
            except Exception as e:
                self._log(f"⚠️  Meta supervisor error: {e}", level="error")
            await asyncio.sleep(META_TICK_SEC)

    def _measure_snapshot(self) -> dict:
        c = self.counters
        return {
            "t": time.time(),
            "discovered": c["discovered"], "fast_ok": c["fast_ok"],
            "fast_tried": c["fast_tried"], "ita_saved": c["ita_saved"],
            "get_peers_sent": c["get_peers_sent"],
            "values_received": c["values_received"],
            "sample_received": c["sample_received"], "dupes": c["dupes"],
        }

    def _compute_rates(self, snap: dict, prev: dict) -> dict:
        dt = max(1, snap["t"] - prev["t"])
        def d(k): return snap[k] - prev[k]
        def safe(a, b): return a / b if b > 0 else 0.0
        d_sample = d("sample_received")
        return {
            "discovered_per_sec": d("discovered") / dt,
            "fast_ok_per_sec":    d("fast_ok") / dt,
            "ita_per_hour":       d("ita_saved") / dt * 3600,
            "values_efficiency":  safe(d("values_received"), d("get_peers_sent")),
            "resolve_efficiency": safe(d("fast_ok"), d("fast_tried")),
            "novelty_ratio":      1.0 - safe(d("dupes"), d_sample) if d_sample > 0 else 1.0,
            "ita_per_mquery":     safe(d("ita_saved") * 1e6, d("get_peers_sent")),
        }

    def _trend(self, key: str) -> float:
        if len(self.meta_history) < META_TREND_WINDOW:
            return 0.0
        vals = [h.get(key, 0) for h in self.meta_history[-META_TREND_WINDOW:]]
        if vals[-1] == 0:
            return 0.0
        n = len(vals)
        sx = sum(range(n)); sy = sum(vals)
        sxy = sum(i * v for i, v in enumerate(vals))
        sxx = sum(i * i for i in range(n))
        den = n * sxx - sx * sx
        if den == 0:
            return 0.0
        slope = (n * sxy - sx * sy) / den
        return slope / max(abs(vals[-1]), 0.01)

    def _sense_resources(self) -> dict:
        rss_mb = web_server.read_rss_mb()
        cpu_temp = web_server.read_cpu_temp()
        ram_pct = rss_mb / max(1, self._total_ram_mb) if self._total_ram_mb else 0
        if self._resolve_queue is not None:
            qsize = self._resolve_queue.qsize()
            queue_pct = qsize / (self._resolve_queue.maxsize or 1)
        else:
            qsize, queue_pct = 0, 0.0
        saturated = (
            ram_pct > SATURATION_RAM_PCT or queue_pct > SATURATION_QUEUE_PCT
            or (cpu_temp > 0 and cpu_temp > SATURATION_CPU_TEMP)
        )
        has_headroom = (
            ram_pct < HEADROOM_RAM_PCT and queue_pct < HEADROOM_QUEUE_PCT
            and (cpu_temp <= 0 or cpu_temp < SATURATION_CPU_TEMP - 15)
        )
        self.sensors = {
            "ram_used_pct": round(ram_pct, 3), "ram_mb": round(rss_mb, 1),
            "queue_pct": round(queue_pct, 3), "queue_size": qsize,
            "cpu_temp": cpu_temp, "worker_pool": self.current_workers,
            "saturated": saturated, "has_headroom": has_headroom,
        }
        return self.sensors

    async def _judge(self, rates: dict):
        """State machine + scaling resource-aware."""
        ratios = [rates.get(k, 0) / self.meta_best_rates[k]
                  for k in self.meta_best_rates if self.meta_best_rates[k] > 0]
        worst = min(ratios) if ratios else 1.0
        trend = self._trend("discovered_per_sec")
        in_decline = trend < -0.05
        in_recovery = trend > 0.05

        fr = self.frontier.stats()
        top_pct = fr.get("frontier_top", 0) / max(1, fr.get("frontier_total", 1))
        now = time.time()

        if self.meta_state == "panic":
            dur = now - self.meta_panic_started
            if dur > META_PANIC_MAX_DURATION and not in_recovery:
                self.meta_state = "plateau"
                self.counters["meta_plateau_accepted"] += 1
                for k in self.meta_best_rates:
                    vals = sorted(h.get(k, 0) for h in self.meta_history)
                    self.meta_best_rates[k] = max(vals[len(vals) // 2], 0)
                self.frontier.epsilon_explore = 0.30
                self.frontier.tick_multiplier = 1.3
                self._log(f"≈ PLATEAU: panic > {META_PANIC_MAX_DURATION//60}min, "
                          f"baseline ricalibrata", level="event")
            elif worst >= META_RECOVER_RATIO and in_recovery:
                self.meta_state = "normal"
                self.counters["meta_recoveries"] += 1
                self.frontier.epsilon_explore = sampler.EPSILON_EXPLORE_NODES_DEFAULT
                self.frontier.tick_multiplier = 1.0
                self._log(f"✓ RECOVERED: {worst*100:.0f}% del best", level="event")
            elif top_pct > META_TOP_SATURATION:
                self._force_frontier_refresh()

        elif self.meta_state == "plateau":
            if worst >= 1.0 or in_recovery:
                self.meta_state = "normal"
                self.frontier.epsilon_explore = sampler.EPSILON_EXPLORE_NODES_DEFAULT
                self.frontier.tick_multiplier = 1.0
                self._log("✓ Plateau superato", level="event")

        elif self.meta_state == "probing":
            if worst < META_PANIC_RATIO or in_decline:
                self._enter_panic(worst, trend, top_pct)
            elif worst >= META_RECOVER_RATIO:
                self.meta_state = "normal"
                self.frontier.epsilon_explore = sampler.EPSILON_EXPLORE_NODES_DEFAULT
                self.frontier.tick_multiplier = 1.0

        else:  # normal
            if worst < META_PANIC_RATIO or (in_decline and worst < META_PROBING_RATIO):
                self._enter_panic(worst, trend, top_pct)
            elif worst < META_PROBING_RATIO:
                self.meta_state = "probing"
                self.counters["meta_probing_triggers"] += 1
                self.frontier.epsilon_explore = 0.25
                self.frontier.tick_multiplier = 1.3
                self._log(f"⚠ PROBING: {worst*100:.0f}% del best", level="event")

        # Scaling risorse
        if self.sensors.get("saturated"):
            await self._scale("down")
        elif self.meta_state == "normal" and self.sensors.get("has_headroom") and not in_decline:
            await self._scale("up")
        elif self.meta_state == "panic" and self.sensors.get("has_headroom"):
            await self._scale("up")

        # DHT saturo di duplicati → rallenta sampling
        if rates.get("novelty_ratio", 1.0) < (1 - META_DUPLICATION_HIGH):
            if self.meta_state in ("normal", "plateau"):
                self.frontier.tick_multiplier = min(self.frontier.tick_multiplier, 0.7)

    def _enter_panic(self, worst: float, trend: float, top_pct: float):
        self.meta_state = "panic"
        self.meta_panic_started = time.time()
        self.counters["meta_panic_triggers"] += 1
        self.frontier.epsilon_explore = sampler.EPSILON_EXPLORE_NODES_MAX
        self.frontier.tick_multiplier = 1.8
        if top_pct > META_TOP_SATURATION:
            self._force_frontier_refresh()
        self._log(f"⚠️  PANIC: {worst*100:.0f}% del best "
                  f"(trend {trend*100:+.1f}%/finestra)", level="event")

    async def _scale(self, direction: str):
        """Scala workers, BEP9 timeout, sampling batch."""
        old_w = self.current_workers
        old_t = self.current_bep9_timeout
        if direction == "up":
            if not self.sensors.get("has_headroom"):
                return
            self.current_workers = min(WORKERS_MAX, self.current_workers + WORKERS_STEP)
            self.current_bep9_timeout = max(
                BEP9_FETCH_TIMEOUT_MIN, self.current_bep9_timeout - 0.25
            )
            self.frontier.sampling_batch = min(200, max(30, self.current_workers // 10))
        elif direction == "down":
            self.current_workers = max(WORKERS_MIN, self.current_workers - WORKERS_STEP)
            self.current_bep9_timeout = min(
                BEP9_FETCH_TIMEOUT_MAX, self.current_bep9_timeout + 0.5
            )
            self.frontier.sampling_batch = max(30, self.current_workers // 10)

        if self.current_workers != old_w:
            await self._adjust_worker_pool(self.current_workers - old_w)
            self._log(f"⚙️  Scaling [{direction}]: workers {old_w}→{self.current_workers} · "
                      f"BEP9 t/o {old_t:.1f}→{self.current_bep9_timeout:.1f}s · "
                      f"batch {self.frontier.sampling_batch}", level="event")

    async def _adjust_worker_pool(self, delta: int):
        if delta > 0:
            for _ in range(delta):
                t = asyncio.create_task(self._resolver_worker(len(self._worker_tasks)))
                self._worker_tasks.append(t)
        elif delta < 0:
            for _ in range(min(abs(delta), len(self._worker_tasks))):
                if self._worker_tasks:
                    self._worker_tasks.pop().cancel()

    def _force_frontier_refresh(self):
        """Frontier dominata da top saturi → libera il 30% peggiore."""
        if not self.frontier or len(self.frontier.nodes) < 100:
            return
        self.counters["meta_purge_forced"] += 1
        scored = sorted(
            ((self.rewards.dht_node_q(ip, port), (ip, port))
             for ip, port in self.frontier.nodes.keys()),
            key=lambda x: -x[0],
        )
        keep = {k for _, k in scored[:int(len(scored) * 0.7)]}
        for prod in self.rewards._ita_producers_dht:
            try:
                ip, ps = prod.rsplit(":", 1)
                keep.add((ip, int(ps)))
            except (ValueError, IndexError):
                pass
        removed = len(self.frontier.nodes) - len(keep)
        self.frontier.nodes = {k: v for k, v in self.frontier.nodes.items() if k in keep}
        self.frontier.purged_total += removed

    # ── Run ────────────────────────────────────────────────────────────────────

    async def run(self):
        cfg = self.cfg
        self._log(f"💾 Database: {cfg.db_path}")
        self.db = await init_db(cfg.db_path)

        try:
            with open("/proc/meminfo") as f:
                for line in f:
                    if line.startswith("MemTotal:"):
                        self._total_ram_mb = int(line.split()[1]) // 1024
                        self._log(f"💻 RAM totale: {self._total_ram_mb} MB")
                        break
        except Exception:
            self._total_ram_mb = 0

        self.geoip.load_static()
        self.frontier = sampler.NodeFrontier(self.rewards)
        self._resolve_queue = asyncio.PriorityQueue(maxsize=WORKERS_MAX * 50)

        my_node_id = dht_node.load_or_create_node_id()
        for port in cfg.dht_ports:
            try:
                proto, transport = await dht_node.start_dht_node(
                    port, self.on_announce, self.on_get_peers,
                    self.on_sample, self.on_nodes, self.on_values,
                )
                self._dht_protocols.append(proto)
                self._dht_transports.append(transport)
                self._log(f"📡 DHT su porta {port}")
            except OSError as e:
                print(f"⚠️  Porta {port} non disponibile: {e}")

        if not self._dht_protocols:
            print("❌ Nessuna porta DHT disponibile")
            return

        smp = sampler.Sampler(
            self._dht_protocols[0], self.frontier, self.rewards, my_node_id
        )

        web = None
        if cfg.web_enabled:
            web = web_server.WebServer(
                cfg.db_path, self.geoip, self.rewards, self.frontier,
                self.counters, self.start_time, self,
            )
            web.start(cfg.web_port)

        tasks = []
        for i in range(cfg.fast_workers):
            t = asyncio.create_task(self._resolver_worker(i))
            self._worker_tasks.append(t)
        tasks.extend(self._worker_tasks)
        tasks.append(asyncio.create_task(self._cleanup_loop()))
        tasks.append(asyncio.create_task(self._capacity_loop()))
        tasks.append(asyncio.create_task(self._meta_supervisor_loop()))
        tasks.append(asyncio.create_task(self._seed_follow_loop()))
        for proto in self._dht_protocols:
            tasks.append(asyncio.create_task(
                dht_node.bootstrap_loop(proto, cfg.bootstrap_interval)
            ))
        tasks.append(asyncio.create_task(smp.sampling_loop()))
        tasks.append(asyncio.create_task(smp.exploration_loop()))
        tasks.append(asyncio.create_task(smp.purge_loop()))
        self.counters["tasks"] = len(tasks)

        if self.log_level == "normal":
            print(f"🚀 DHT crawler ITA v1.0 (PID {os.getpid()})")
            print(f"   {len(self._dht_protocols)} DHT · {cfg.fast_workers} resolvers")
            print(f"   GET_PEERS_FANOUT: {GET_PEERS_FANOUT}")
            print(f"   Seed follow ogni {SEED_FOLLOW_EVERY//60}min")
            print(f"   Meta-supervisor: rate ogni {META_TICK_SEC}s")
            if cfg.web_enabled:
                print(f"   Web UI: http://localhost:{cfg.web_port}")
            print()
        elif self.log_level == "quiet":
            print(f"🚀 DHT crawler ITA (PID {os.getpid()}) — quiet")
        # log_level == "errors": nessun banner, solo errori critici

        stop_event = asyncio.Event()
        loop = asyncio.get_running_loop()
        for sig in (signal.SIGINT, signal.SIGTERM):
            try:
                loop.add_signal_handler(sig, stop_event.set)
            except NotImplementedError:
                pass
        await stop_event.wait()

        self._log("\n⏹  Arresto in corso...")
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        for tr in self._dht_transports:
            tr.close()
        await self.db.close()
        if web:
            web.stop()
        self._log("✅ Arresto completato")


async def main():
    cfg = Config.from_args()
    await Crawler(cfg).run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        sys.exit(0)
