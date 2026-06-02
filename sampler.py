"""
sampler.py — esplorazione attiva guidata da reward.

Ogni decisione di sampling è guidata dal Q-score del dht_node:

  - Q ≥ 60   (ITA producer): sample ogni 20s
  - Q ≥ 30   (top):          sample ogni 60s
  - Q ≥ 10   (good):         sample ogni 5 min
  - Q > 0    (rispondente):  sample ogni 30 min
  - Q ≤ 0    (morto/ignoto): nessun sample

La frontiera resta limitata in dimensione (max adattivo in base a RAM).
"""

import asyncio
import os
import random
import time

from _log import log_info, log_error


# ── Loop sampling: parametri base (modificabili dal Supervisor) ───────────────
# Queste sono DEFAULT iniziali. Il MetaSupervisor in crawler.py li regola
# dinamicamente per massimizzare i rate.
SAMPLING_TICK = 5         # ogni N secondi rivaluta la coda
EXPLORATION_TICK = 30     # find_node ogni N secondi

# Frontiera (cap dinamico via adjust_capacity)
FRONTIER_MIN = 1000
FRONTIER_MAX = 8000
PURGE_EVERY = 300         # 5 min
PURGE_Q_THRESHOLD = -5.0  # nodi sotto Q -5 vengono purgati

# Epsilon explore: frazione di slot di sampling dedicati a sconosciuti
# Modificabile dinamicamente per spingere exploration quando i rate calano
EPSILON_EXPLORE_NODES_DEFAULT = 0.15
EPSILON_EXPLORE_NODES_MAX     = 0.50    # tetto massimo quando in panic mode


class NodeFrontier:
    """
    Frontiera dei nodi DHT conosciuti.

    Memorizza solo metadata minimali (nid, last_seen, last_sample).
    Il vero "score" del nodo è in rewards.nodes — qui teniamo solo i dati
    necessari per la schedulazione (last_sample) e la purga.
    """

    def __init__(self, rewards_system):
        self.rewards = rewards_system
        # (ip, port) → {"nid": bytes, "last_seen": float, "last_sample": float}
        self.nodes: dict[tuple[str, int], dict] = {}

        self.max_nodes = 2000
        self.samples_sent = 0

        # Parametri tunable dal MetaSupervisor (esposti via attributo)
        # epsilon_explore: frazione di slot di sampling dedicati a sconosciuti
        # Cresce quando i rate calano per forzare scoperta di nuovi nodi
        self.epsilon_explore = EPSILON_EXPLORE_NODES_DEFAULT
        # Moltiplicatore sulla velocità dei loop: 1.0 default, fino a 2.0
        # quando il sistema "spinge" per recuperare throughput
        self.tick_multiplier = 1.0
        # Sampling batch: quanti nodi DHT campioniamo per tick.
        # Scala con i workers per evitare la "starvation": se ho tanti workers
        # ma poco volume di hash, i workers attendono in queue vuota.
        self.sampling_batch = 30
        self.samples_received = 0
        self.find_node_sent = 0
        self.purged_total = 0

    def add_node(self, nid: bytes, ip: str, port: int):
        if not (0 < port < 65536):
            return
        if (not ip or ip.startswith("127.") or ip.startswith("0.")
                or ip.startswith("10.") or ip.startswith("192.168.")):
            return

        key = (ip, port)
        now = time.time()

        if key in self.nodes:
            self.nodes[key]["last_seen"] = now
            return

        self.nodes[key] = {
            "nid": nid,
            "last_seen": now,
            "last_sample": 0.0,
        }

        if len(self.nodes) > self.max_nodes:
            self.purge()

    def mark_sampled(self, ip: str, port: int):
        info = self.nodes.get((ip, port))
        if info:
            info["last_sample"] = time.time()

    def pick_for_sampling(self, max_n: int = 30) -> list[tuple[str, int]]:
        """
        Seleziona i nodi da campionare ORA.
        Decisione basata su rewards.sample_interval() per ogni nodo.
        """
        now = time.time()
        eligible = []

        # Snapshot iniziale: sample_interval e dht_node_q modificano lo store
        # del reward system durante il decay → iterare direttamente romperebbe.
        snapshot = list(self.nodes.items())

        for (ip, port), info in snapshot:
            interval = self.rewards.sample_interval(ip, port)
            if interval == 0:
                continue  # nodo morto/ignorato

            since_last = now - info["last_sample"] if info["last_sample"] > 0 else 999999
            if since_last < interval:
                continue

            q = self.rewards.dht_node_q(ip, port)
            eligible.append((q, ip, port))

        eligible.sort(key=lambda x: -x[0])

        # Top picks (exploit) — epsilon dinamico, modificato dal supervisor
        eps = self.epsilon_explore
        n_exploit = int(max_n * (1 - eps))
        exploit = [(ip, port) for _, ip, port in eligible[:n_exploit]]
        exploit_set = set(exploit)

        # Explore: nodi mai campionati prima, non già in exploit
        n_explore = max_n - len(exploit)
        unsampled = [
            (ip, port) for (ip, port), info in snapshot
            if info["last_sample"] == 0 and (ip, port) not in exploit_set
        ]
        random.shuffle(unsampled)
        explore = unsampled[:n_explore]

        return exploit + explore

    def purge(self):
        """
        Purga i nodi con Q < soglia (morti per il reward system) e
        rispetta il cap max_nodes.
        """
        before = len(self.nodes)

        # Pass 1: nodi con Q troppo basso (snapshot per evitare mutazioni)
        to_purge = []
        for (ip, port), info in list(self.nodes.items()):
            q = self.rewards.dht_node_q(ip, port)
            if q < PURGE_Q_THRESHOLD:
                to_purge.append((ip, port))

        for key in to_purge:
            self.nodes.pop(key, None)

        # Pass 2: se ancora sopra il cap, taglia i peggiori per Q (esclusi top)
        if len(self.nodes) > self.max_nodes:
            keys_snapshot = list(self.nodes.keys())
            scored = [
                (self.rewards.dht_node_q(ip, port), (ip, port))
                for (ip, port) in keys_snapshot
            ]
            scored.sort(key=lambda x: -x[0])
            target = self.max_nodes * 80 // 100
            keep_keys = {k for _, k in scored[:target]}
            self.nodes = {k: v for k, v in self.nodes.items() if k in keep_keys}

        diff = before - len(self.nodes)
        self.purged_total += diff
        if diff > 0:
            log_info(f"🧹 Frontier: {before} → {len(self.nodes)} (purged {diff})")

    def adjust_capacity(self, rss_mb: float, total_ram_mb: int):
        if total_ram_mb == 0:
            return
        ram_pct = rss_mb / total_ram_mb
        if ram_pct < 0.15:
            self.max_nodes = FRONTIER_MAX
        elif ram_pct < 0.30:
            self.max_nodes = 5000
        elif ram_pct < 0.50:
            self.max_nodes = 3000
        else:
            self.max_nodes = FRONTIER_MIN

    def stats(self) -> dict:
        # Conta i nodi per fascia di Q.
        # Snapshot delle chiavi: dht_node_q applica decay e modifica lo store,
        # iterando direttamente provocheremmo 'dict changed during iteration'.
        bucket_top = 0
        bucket_good = 0
        bucket_ok = 0
        bucket_unknown = 0
        bucket_bad = 0

        for (ip, port) in list(self.nodes.keys()):
            q = self.rewards.dht_node_q(ip, port)
            if q >= 100:
                bucket_top += 1
            elif q >= 20:
                bucket_good += 1
            elif q > 0:
                bucket_ok += 1
            elif q == 0:
                bucket_unknown += 1
            else:
                bucket_bad += 1

        return {
            "frontier_total": len(self.nodes),
            "frontier_max": self.max_nodes,
            "frontier_top": bucket_top,
            "frontier_good": bucket_good,
            "frontier_ok": bucket_ok,
            "frontier_unknown": bucket_unknown,
            "frontier_bad": bucket_bad,
            "samples_sent": self.samples_sent,
            "samples_received": self.samples_received,
            "find_node_sent": self.find_node_sent,
            "purged_total": self.purged_total,
        }


class Sampler:
    """
    Orchestratore di sampling adattivo.

    Loop principali:
      - sampling_loop: ogni 5s ricalcola chi campionare ORA via BEP51
      - exploration_loop: ogni 30s manda find_node random
      - purge_loop: ogni 5 min pulisce nodi sterili
    """

    def __init__(self, dht_protocol, frontier: NodeFrontier, rewards_system, my_node_id: bytes):
        self.dht = dht_protocol
        self.frontier = frontier
        self.rewards = rewards_system
        self.my_node_id = my_node_id

    async def sampling_loop(self):
        await asyncio.sleep(15)
        while True:
            try:
                # 30 nodi per tick = molto aggressivo
                # Batch dinamico: scala con il numero di worker per evitare
                # starvation (workers fermi in coda vuota se il sampling è lento)
                nodes = self.frontier.pick_for_sampling(max_n=self.frontier.sampling_batch)
                for ip, port in nodes:
                    target = os.urandom(20)
                    self.dht.send_sample_infohashes((ip, port), target)
                    self.frontier.mark_sampled(ip, port)
                    self.frontier.samples_sent += 1
                    await asyncio.sleep(0.003)
            except Exception as e:
                log_error(f"⚠️  Sampling loop error: {e}")
            # Tick dinamico: il MetaSupervisor lo accorcia se i rate calano
            await asyncio.sleep(SAMPLING_TICK / max(0.1, self.frontier.tick_multiplier))

    async def exploration_loop(self):
        await asyncio.sleep(20)
        while True:
            try:
                # find_node verso i top Q (sono i più "centrali" per noi)
                all_keys = list(self.frontier.nodes.keys())
                if not all_keys:
                    await asyncio.sleep(EXPLORATION_TICK)
                    continue

                # Batch scala con sampling_batch (entrambi sono proporzionali a workers)
                eps = self.frontier.epsilon_explore
                batch = self.frontier.sampling_batch
                n_top = max(5, int(batch * (1 - eps)))
                n_random = max(5, int(batch * eps))

                scored = [
                    (self.rewards.dht_node_q(ip, port), (ip, port))
                    for ip, port in all_keys
                ]
                scored.sort(key=lambda x: -x[0])
                top_targets = [k for _, k in scored[:n_top]]
                random.shuffle(all_keys)
                random_targets = all_keys[:n_random]

                for ip, port in top_targets + random_targets:
                    target = os.urandom(20)
                    self.dht.send_find_node((ip, port), target)
                    self.frontier.find_node_sent += 1
                    await asyncio.sleep(0.005)
            except Exception as e:
                log_error(f"⚠️  Exploration loop error: {e}")
            await asyncio.sleep(EXPLORATION_TICK / max(0.1, self.frontier.tick_multiplier))

    async def purge_loop(self):
        await asyncio.sleep(PURGE_EVERY)
        while True:
            try:
                self.frontier.purge()
                self.rewards.cleanup_all()
            except Exception as e:
                log_error(f"⚠️  Purge loop error: {e}")
            await asyncio.sleep(PURGE_EVERY)
