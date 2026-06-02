"""
rewards.py — sistema reward/punishment a 5 popolazioni.

Caratteristiche chiave:

1. SCALA LOGARITMICA: Q cresce con dampening, non si satura.
   Q parte da 0, dopo un ITA arriva a ~100, dopo 5 ITA a ~350, dopo 20 a ~700.
   Senza dampening saturerebbe rapidamente al cap (Q_MAX=10000).

2. PUNIZIONI MORBIDE per timeout: la maggior parte dei peer BT è dietro NAT,
   il timeout è normale, non un fallimento che merita punizione forte.

3. RECENCY BIAS: i Q-score hanno un bonus +20% per i risultati degli ultimi
   10 minuti. Aiuta a privilegiare chi è attivo ORA.

4. ITA PRODUCERS: tracciamo letteralmente quali entità (seed, dht, subnet)
   hanno portato a ITA confermati. Sono "oro puro": sempre prioritari, mai
   scartati dai filtri, marcatura permanente.

5. POPOLAZIONI SEPARATE:
   - dht_nodes:   mittenti BEP51 e rispondenti get_peers/find_node
                  (CARTELLI INDICATORI: non hanno torrent ma sanno dove)
   - seed_peers:  rispondenti BEP9 (DESTINAZIONI: hanno i torrent)
   - hashes:      infohash dei torrent
   - subnets:     /24 dei seed peers (identifica seedbox/provider)
   - dht_subnets: /24 dei DHT nodes
"""

import random
import time


# ── Costanti reward ────────────────────────────────────────────────────────────

# DHT NODES (mittenti BEP51 e rispondenti get_peers)
DHTN_R_ITA_INDIRECT  = 30.0   # ha portato a un ITA (cascade indiretto)
DHTN_R_VALUES        =  2.0   # ha risposto a get_peers con peer reali
DHTN_R_NODES         =  0.2   # ha risposto a find_node con nuovi nodi
DHTN_R_SAMPLE_RET    =  0.5   # ha risposto a sample_infohashes
DHTN_P_SILENCE       = -1.0
DHTN_P_HARD_SILENCE  = -5.0

# SEED PEERS (rispondenti BEP9)
SEED_R_ITA           = 50.0   # 🎉 JACKPOT
SEED_R_RESOLVED      =  5.0
SEED_R_FAST          =  8.0   # risolto in < 1s
SEED_P_TIMEOUT       = -0.3   # morbida: NAT è normale

# HASHES
HASH_R_ITA           = 30.0
HASH_R_RESOLVED      =  3.0
HASH_P_TIMEOUT       = -0.3
HASH_P_HARD          = -2.0

# SUBNETS dei seed peers (/24)
SUBNET_R_ITA         = 20.0
SUBNET_R_RESOLVED    =  1.0
SUBNET_P_TIMEOUT     = -0.05

# SUBNETS dei DHT nodes (/24)
DHT_SUBNET_R_ITA     = 10.0
DHT_SUBNET_R_VALUES  =  0.5


# Decay: ogni ora il Q diminuisce di questa frazione (half-life ~6h)
DECAY_PER_HOUR = 0.891

# Limiti hard (raramente raggiunti grazie a log_growth)
Q_MAX = 10000.0
Q_MIN = -100.0

# Recency bonus: +20% sul Q per chi è stato rewardato negli ultimi 10 min
RECENCY_WINDOW = 600
RECENCY_BONUS  = 0.20

EPSILON_EXPLORE = 0.15


def log_growth(current: float, delta: float) -> float:
    """
    Crescita logaritmica per evitare saturazione.

    Idea: se delta > 0 (reward), la crescita è proporzionalmente meno forte
    man mano che Q diventa grande. Q va da 0 a 100 con un singolo ITA, da
    100 a 130 con un secondo ITA, ecc.

    Formula: new = current + delta * dampening
    dampening = 1 / (1 + |current| / 100)

    Per current=0   → dampening=1.0 → +100 = 100
    Per current=100 → dampening=0.5 → +100 = 150
    Per current=500 → dampening=0.17 → +100 = 517
    """
    if delta > 0:
        dampening = 1.0 / (1.0 + max(0, current) / 100.0)
        return current + delta * dampening
    else:
        # Le punizioni rimangono lineari (vogliamo poter punire forte)
        return current + delta


# ── QStore ─────────────────────────────────────────────────────────────────────


class QStore:
    """
    Store di Q-score con crescita logaritmica e decay on-read.
    """

    def __init__(self, name: str, default: float = 0.0):
        self.name = name
        self.default = default
        # key -> (q_value, last_update_time, last_reward_time)
        self._store: dict[str, tuple[float, float, float]] = {}
        self.updates = 0
        self.rewards = 0
        self.punishments = 0

    def get(self, key: str) -> float:
        """Ritorna Q decay-ato + eventuale recency bonus."""
        if key not in self._store:
            return self.default
        q, t_update, t_reward = self._store[key]
        now = time.time()
        hours_elapsed = (now - t_update) / 3600
        if hours_elapsed > 0.1:
            q *= (DECAY_PER_HOUR ** hours_elapsed)
            self._store[key] = (q, now, t_reward)

        # Recency bonus: se rewardato negli ultimi 10 min, +20% del Q
        if q > 0 and t_reward > 0:
            since_reward = now - t_reward
            if since_reward < RECENCY_WINDOW:
                q = q * (1 + RECENCY_BONUS * (1 - since_reward / RECENCY_WINDOW))

        return q

    def update(self, key: str, delta: float):
        """Applica delta con crescita logaritmica."""
        now = time.time()
        if key in self._store:
            current = self.get(key)
            _, _, last_reward_t = self._store[key]
        else:
            current = self.default
            last_reward_t = 0

        new_q = log_growth(current, delta)
        new_q = max(Q_MIN, min(Q_MAX, new_q))

        # Aggiorna last_reward_time solo se delta > 0
        if delta > 0:
            last_reward_t = now

        self._store[key] = (new_q, now, last_reward_t)

        self.updates += 1
        if delta > 0:
            self.rewards += 1
        elif delta < 0:
            self.punishments += 1

    def top(self, n: int = 20) -> list[tuple[str, float]]:
        # Snapshot delle chiavi prima di iterare: self.get() può modificare
        # _store (per il decay), quindi iterando direttamente otterremmo
        # 'dictionary changed size during iteration' su carichi concorrenti.
        keys = list(self._store.keys())
        items = [(k, self.get(k)) for k in keys]
        items.sort(key=lambda x: -x[1])
        return items[:n]

    def size(self) -> int:
        return len(self._store)

    def stats(self) -> dict:
        if not self._store:
            return {"size": 0, "max": 0, "median": 0, "positive": 0,
                    "updates": self.updates, "rewards": self.rewards,
                    "punishments": self.punishments}
        # Snapshot per evitare mutazioni durante iter
        values = [v[0] for v in list(self._store.values())]
        values.sort()
        positive = sum(1 for v in values if v > 0)
        return {
            "size": len(values),
            "max": round(values[-1], 1),
            "median": round(values[len(values) // 2], 1),
            "positive": positive,
            "updates": self.updates,
            "rewards": self.rewards,
            "punishments": self.punishments,
        }

    def cleanup(self, threshold: float = -20.0, max_size: int = 50000):
        # Snapshot iniziale per evitare mutazioni durante iterazione
        store_items = list(self._store.items())
        if (len(store_items) <= max_size
                and not any(item[1][0] < threshold for item in store_items)):
            return 0
        before = len(store_items)
        self._store = {k: v for k, v in store_items if v[0] > threshold}
        if len(self._store) > max_size:
            sorted_items = sorted(self._store.items(), key=lambda x: -x[1][0])
            self._store = dict(sorted_items[:max_size])
        return before - len(self._store)


# ── RewardSystem ────────────────────────────────────────────────────────────────


class RewardSystem:
    """
    5 popolazioni separate + tracking degli ITA producers.
    """

    def __init__(self):
        self.dht_nodes = QStore("dht_nodes")
        self.seed_peers = QStore("seed_peers")
        self.hashes = QStore("hashes")
        self.subnets = QStore("subnets")
        self.dht_subnets = QStore("dht_subnets")

        # Set di chiavi che hanno PROVATAMENTE prodotto un ITA. Mai dimenticati.
        self._ita_producers_seed: set[str] = set()
        self._ita_producers_dht: set[str] = set()
        self._ita_producers_subnet: set[str] = set()

    @staticmethod
    def _subnet_of(ip: str) -> str:
        parts = ip.split(".")
        if len(parts) != 4:
            return ""
        return f"{parts[0]}.{parts[1]}.{parts[2]}.0/24"

    @staticmethod
    def _key(ip: str, port: int) -> str:
        return f"{ip}:{port}"

    # ── Reward DHT NODES ─────────────────────────────────────────────────────

    def reward_sample_returned(self, node_ip: str, node_port: int, n: int):
        # bonus proporzionale al numero di hash, ma cap a 1.0
        bonus = min(n / 20.0, 1.0) * DHTN_R_SAMPLE_RET
        self.dht_nodes.update(self._key(node_ip, node_port), bonus)

    def reward_values_returned(self, node_ip: str, node_port: int, n_peers: int):
        bonus = min(n_peers / 5.0, 1.0) * DHTN_R_VALUES
        self.dht_nodes.update(self._key(node_ip, node_port), bonus)
        self.dht_subnets.update(self._subnet_of(node_ip), DHT_SUBNET_R_VALUES)

    def reward_nodes_returned(self, node_ip: str, node_port: int, n: int):
        bonus = min(n / 8.0, 1.0) * DHTN_R_NODES
        self.dht_nodes.update(self._key(node_ip, node_port), bonus)

    def punish_silence(self, node_ip: str, node_port: int, hard: bool = False):
        penalty = DHTN_P_HARD_SILENCE if hard else DHTN_P_SILENCE
        self.dht_nodes.update(self._key(node_ip, node_port), penalty)

    # ── Reward SEED PEERS ────────────────────────────────────────────────────

    def reward_seed_resolved(self, peer_ip: str, peer_port: int,
                              hash_hex: str, resolve_ms: int,
                              dht_node_origin: tuple = None):
        if resolve_ms < 1000:
            self.seed_peers.update(self._key(peer_ip, peer_port), SEED_R_FAST)
            self.hashes.update(hash_hex, HASH_R_RESOLVED * 2)
        else:
            self.seed_peers.update(self._key(peer_ip, peer_port), SEED_R_RESOLVED)
            self.hashes.update(hash_hex, HASH_R_RESOLVED)
        self.subnets.update(self._subnet_of(peer_ip), SUBNET_R_RESOLVED)
        if dht_node_origin:
            self.dht_nodes.update(self._key(*dht_node_origin),
                                  DHTN_R_VALUES * 0.5)

    def reward_seed_ita(self, peer_ip: str, peer_port: int, hash_hex: str,
                         dht_node_origin: tuple = None):
        """🎉 ITA confermato: cascade su tutta la catena + marca producers."""
        seed_key = self._key(peer_ip, peer_port)
        subnet_key = self._subnet_of(peer_ip)

        self.seed_peers.update(seed_key, SEED_R_ITA)
        self.hashes.update(hash_hex, HASH_R_ITA)
        self.subnets.update(subnet_key, SUBNET_R_ITA)

        # Marca come "producer" — è una distinzione permanente
        self._ita_producers_seed.add(seed_key)
        self._ita_producers_subnet.add(subnet_key)

        if dht_node_origin:
            dht_key = self._key(*dht_node_origin)
            self.dht_nodes.update(dht_key, DHTN_R_ITA_INDIRECT)
            self.dht_subnets.update(self._subnet_of(dht_node_origin[0]),
                                    DHT_SUBNET_R_ITA)
            self._ita_producers_dht.add(dht_key)

    def punish_seed_timeout(self, peer_ip: str, peer_port: int,
                             hash_hex: str = None):
        """Timeout: punizione MOLTO morbida (NAT è normale)."""
        self.seed_peers.update(self._key(peer_ip, peer_port), SEED_P_TIMEOUT)
        self.subnets.update(self._subnet_of(peer_ip), SUBNET_P_TIMEOUT)
        if hash_hex:
            self.hashes.update(hash_hex, HASH_P_TIMEOUT)

    # ── Query Q-score ──────────────────────────────────────────────────────────

    def dht_node_q(self, ip: str, port: int) -> float:
        return self.dht_nodes.get(self._key(ip, port))

    def seed_peer_q(self, ip: str, port: int) -> float:
        return self.seed_peers.get(self._key(ip, port))

    def subnet_q(self, ip: str) -> float:
        return self.subnets.get(self._subnet_of(ip))

    def dht_subnet_q(self, ip: str) -> float:
        return self.dht_subnets.get(self._subnet_of(ip))

    def hash_q(self, hash_hex: str) -> float:
        return self.hashes.get(hash_hex)

    def seed_score(self, ip: str, port: int) -> float:
        """Score combinato per il seed: peer + subnet + bonus producer."""
        score = self.seed_peer_q(ip, port) + 0.3 * self.subnet_q(ip)
        if self._key(ip, port) in self._ita_producers_seed:
            score += 100  # bonus permanente per ITA producers
        if self._subnet_of(ip) in self._ita_producers_subnet:
            score += 50
        return score

    def dht_node_score(self, ip: str, port: int) -> float:
        score = self.dht_node_q(ip, port) + 0.3 * self.dht_subnet_q(ip)
        if self._key(ip, port) in self._ita_producers_dht:
            score += 80
        return score

    def is_ita_producer_seed(self, ip: str, port: int) -> bool:
        return self._key(ip, port) in self._ita_producers_seed

    def is_ita_producer_subnet(self, ip: str) -> bool:
        return self._subnet_of(ip) in self._ita_producers_subnet

    # ── Sample interval ──────────────────────────────────────────────────────

    def sample_interval(self, ip: str, port: int) -> int:
        """
        Frequenza sampling DHT node:
        - Producer di ITA conosciuto → 20s (i nostri ori)
        - Q >= 30 → 60s (top)
        - Q >= 10 → 5min (good)
        - Q > 0  → 30min (ok)
        - Q <= 0 → 0
        """
        if self._key(ip, port) in self._ita_producers_dht:
            return 20
        q = self.dht_node_q(ip, port)
        if q >= 30:
            return 60
        if q >= 10:
            return 300
        if q > 0:
            return 1800
        return 0

    # ── Top selections ───────────────────────────────────────────────────────

    def top_dht_nodes(self, n: int = 50) -> list[tuple[str, float]]:
        return self.dht_nodes.top(n)

    def top_seed_peers(self, n: int = 50) -> list[tuple[str, float]]:
        return self.seed_peers.top(n)

    def top_subnets(self, n: int = 20) -> list[tuple[str, float]]:
        return self.subnets.top(n)

    def top_dht_subnets(self, n: int = 20) -> list[tuple[str, float]]:
        return self.dht_subnets.top(n)

    def select_dht_nodes_for_query(
        self, n: int, candidates: list[tuple[str, int]]
    ) -> list[tuple[str, int]]:
        """ε-greedy con priorità ai producer ITA."""
        if not candidates:
            return []

        # I producer ITA vanno sempre prima di tutto
        producers = [c for c in candidates
                     if self._key(*c) in self._ita_producers_dht]
        others = [c for c in candidates
                  if self._key(*c) not in self._ita_producers_dht]

        n_explore = max(1, int(n * EPSILON_EXPLORE))
        n_exploit = n - n_explore - len(producers)
        if n_exploit < 0:
            n_exploit = 0

        scored = [(self.dht_node_score(ip, p), (ip, p)) for ip, p in others]
        scored.sort(key=lambda x: -x[0])
        exploit = [c for _, c in scored[:n_exploit]]
        exploit_set = set(exploit) | set(producers)
        unknown = [c for q, c in scored
                   if -1 < q < 3 and c not in exploit_set]
        if len(unknown) >= n_explore:
            explore = random.sample(unknown, n_explore)
        else:
            remaining = [c for _, c in scored[n_exploit:] if c not in exploit_set]
            explore = random.sample(remaining, min(n_explore, len(remaining)))

        return producers + exploit + explore

    # ── Cleanup ────────────────────────────────────────────────────────────────

    def cleanup_all(self) -> int:
        n = 0
        n += self.dht_nodes.cleanup(threshold=-20.0, max_size=20000)
        n += self.seed_peers.cleanup(threshold=-10.0, max_size=20000)
        n += self.hashes.cleanup(threshold=-5.0, max_size=50000)
        n += self.subnets.cleanup(threshold=-5.0, max_size=10000)
        n += self.dht_subnets.cleanup(threshold=-5.0, max_size=10000)
        if n > 0:
            print(f"🧠 RewardSystem cleanup: -{n} entry")
        return n

    def stats(self) -> dict:
        return {
            "rs_dht_nodes": self.dht_nodes.stats(),
            "rs_seed_peers": self.seed_peers.stats(),
            "rs_hashes": self.hashes.stats(),
            "rs_subnets": self.subnets.stats(),
            "rs_dht_subnets": self.dht_subnets.stats(),
            "ita_producers_seed": len(self._ita_producers_seed),
            "ita_producers_dht": len(self._ita_producers_dht),
            "ita_producers_subnet": len(self._ita_producers_subnet),
        }
