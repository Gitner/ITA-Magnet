"""
dht_node.py — nodo DHT minimale con supporto BEP51.

Filosofia: NON è un'implementazione completa del DHT (niente routing table
strutturata, niente Kademlia distance, niente persistenza nodi vicini).
È un "esploratore parassita" che:

  1. Si pianta sulla rete con un NodeID stabile
  2. Risponde correttamente a ping/find_node/get_peers/announce_peer
     (così i nodi che ci conoscono ci continuano a parlare)
  3. Manda get_peers e sample_infohashes (BEP51) ai nodi conosciuti
     per scoprire hash che circolano

Il vantaggio rispetto a un DHT completo: RAM costante (~10-20MB), zero
goroutine/thread leak, comportamento prevedibile.

Lo svantaggio: copriamo meno keyspace di un nodo "buono". Compensiamo
con sampling attivo aggressivo (BEP51).
"""

import asyncio
import os
import socket
import struct
import time
from collections import deque
from pathlib import Path
from typing import Callable, Optional

from _log import log_info


# ── Costanti DHT ─────────────────────────────────────────────────────────────────

# Bootstrap nodes pubblici (BitTorrent standard)
BOOTSTRAP_NODES = [
    ("router.bittorrent.com", 6881),
    ("dht.transmissionbt.com", 6881),
    ("router.utorrent.com", 6881),
    ("dht.libtorrent.org", 25401),
    ("router.bitcomet.com", 6881),
]

# File dove salviamo il NodeID per persistenza tra restart
NODE_ID_FILE = "node_id.bin"

# BEP51 sample_infohashes: di default un nodo risponde con max 50 hash
# e suggerisce un refresh interval di 6 ore. Rispettiamo.
SAMPLE_MIN_INTERVAL = 6 * 3600   # 6 ore tra sample dello stesso nodo
SAMPLE_FALLBACK = 1 * 3600       # se la coda è vuota, scendi a 1 ora


# ── Bencode (riutilizzato da bep9_fetch ma con encoder) ─────────────────────────


def bencode(obj) -> bytes:
    """Encoder bencode per dict, list, int, bytes, str."""
    if isinstance(obj, bytes):
        return f"{len(obj)}:".encode() + obj
    if isinstance(obj, str):
        b = obj.encode()
        return f"{len(b)}:".encode() + b
    if isinstance(obj, bool):
        return f"i{1 if obj else 0}e".encode()  # bool prima di int
    if isinstance(obj, int):
        return f"i{obj}e".encode()
    if isinstance(obj, dict):
        out = b"d"
        for k in sorted(obj.keys()):
            kb = k.encode() if isinstance(k, str) else k
            out += bencode(kb) + bencode(obj[k])
        return out + b"e"
    if isinstance(obj, list):
        out = b"l"
        for item in obj:
            out += bencode(item)
        return out + b"e"
    raise TypeError(f"bencode: tipo non supportato {type(obj)}")


def bdecode(data: bytes):
    """Wrapper che ritorna solo il valore."""
    val, _ = _bdec_at(data, 0)
    return val


def _bdec_at(data: bytes, pos: int):
    if pos >= len(data):
        raise ValueError("EOF")
    c = data[pos:pos + 1]
    if c == b"i":
        end = data.index(b"e", pos)
        return int(data[pos + 1:end]), end + 1
    if c == b"d":
        result = {}
        pos += 1
        while pos < len(data) and data[pos:pos + 1] != b"e":
            key, pos = _bdec_at(data, pos)
            if not isinstance(key, bytes):
                raise ValueError("non-string dict key")
            val, pos = _bdec_at(data, pos)
            result[key] = val
        return result, pos + 1
    if c == b"l":
        result = []
        pos += 1
        while pos < len(data) and data[pos:pos + 1] != b"e":
            val, pos = _bdec_at(data, pos)
            result.append(val)
        return result, pos + 1
    colon = data.index(b":", pos)
    length = int(data[pos:colon])
    end = colon + 1 + length
    if end > len(data):
        raise ValueError("string truncated")
    return data[colon + 1:end], end


# ── Helper format BEP-compact ────────────────────────────────────────────────────


def compact_node_decode(data: bytes) -> list[tuple[bytes, str, int]]:
    """
    Parse compact node info (BEP5): blocchi da 26 byte:
      20B node_id + 4B IP + 2B port (big-endian).
    Ritorna lista di (node_id, ip_str, port).
    """
    out = []
    for i in range(0, len(data) - 25, 26):
        chunk = data[i:i + 26]
        nid = chunk[:20]
        ip = ".".join(str(b) for b in chunk[20:24])
        port = struct.unpack(">H", chunk[24:26])[0]
        if port > 0:
            out.append((nid, ip, port))
    return out


def compact_peer_decode(data) -> list[tuple[str, int]]:
    """
    Parse compact peer info (BEP5): per ogni peer, blocco da 6 byte
    (4B IP + 2B port). data può essere bytes o lista di bytes (some clients).
    """
    out = []
    if isinstance(data, list):
        items = data
    else:
        items = [data[i:i + 6] for i in range(0, len(data), 6)]
    for chunk in items:
        if len(chunk) != 6:
            continue
        ip = ".".join(str(b) for b in chunk[:4])
        port = struct.unpack(">H", chunk[4:6])[0]
        if port > 0:
            out.append((ip, port))
    return out


def compact_infohashes_decode(data: bytes) -> list[bytes]:
    """BEP51: la risposta 'samples' contiene N infohash da 20 byte."""
    out = []
    for i in range(0, len(data) - 19, 20):
        out.append(data[i:i + 20])
    return out


# ── NodeID management ───────────────────────────────────────────────────────────


def load_or_create_node_id() -> bytes:
    """
    Carica il NodeID dal file se esiste, altrimenti ne genera uno nuovo
    e lo salva. La persistenza fa sì che i nodi DHT che ci hanno
    "imparato" continuino a mandarci traffico tra restart.
    """
    p = Path(NODE_ID_FILE)
    if p.exists():
        data = p.read_bytes()
        if len(data) == 20:
            return data
    new_id = os.urandom(20)
    p.write_bytes(new_id)
    return new_id


# ── Protocollo DHT ───────────────────────────────────────────────────────────────


class DHTProtocol(asyncio.DatagramProtocol):
    """
    Implementa un nodo DHT minimo (BEP5) + BEP51 sample_infohashes.

    Riceve announce_peer e get_peers da altri nodi → estrae infohash + peer
    e invoca on_announce / on_get_peers per il crawler.

    Manda find_node, get_peers, sample_infohashes ai nodi noti per
    esplorare il keyspace.
    """

    def __init__(
        self,
        node_id: bytes,
        on_announce: Callable[[bytes, str, int], None],
        on_get_peers: Callable[[bytes, str, int], None],
        on_sample: Callable[[list[bytes], str, int], None],
        on_nodes: Callable[[list[tuple[bytes, str, int]]], None],
        on_values: Optional[Callable[[bytes, list[tuple[str, int]], str, int], None]] = None,
    ):
        self.node_id = node_id
        self.on_announce = on_announce
        self.on_get_peers = on_get_peers
        self.on_sample = on_sample
        self.on_nodes = on_nodes
        self.on_values = on_values
        self.transport: Optional[asyncio.DatagramTransport] = None
        self._pending: dict[bytes, tuple[str, bytes]] = {}
        self._tx_counter = 0

        # Counters
        self.rx_announce = 0
        self.rx_get_peers = 0
        self.rx_find_node = 0
        self.rx_ping = 0
        self.rx_samples = 0
        self.tx_queries = 0
        self.errors = 0

    def connection_made(self, transport):
        self.transport = transport

    def connection_lost(self, exc):
        self.transport = None

    def datagram_received(self, data: bytes, addr: tuple[str, int]):
        try:
            msg = bdecode(data)
        except (ValueError, IndexError):
            self.errors += 1
            return

        if not isinstance(msg, dict):
            return

        msg_type = msg.get(b"y")

        if msg_type == b"q":
            self._handle_query(msg, addr)
        elif msg_type == b"r":
            self._handle_response(msg, addr)
        # 'e' (error) — ignoriamo silenziosamente

    # ── Gestione query in arrivo ────────────────────────────────────────────────

    def _handle_query(self, msg: dict, addr: tuple[str, int]):
        q = msg.get(b"q")
        args = msg.get(b"a", {})
        tx = msg.get(b"t", b"")

        if not isinstance(args, dict):
            return

        if q == b"ping":
            self.rx_ping += 1
            self._reply(tx, addr, {b"id": self.node_id})

        elif q == b"find_node":
            self.rx_find_node += 1
            # Rispondiamo con nodes vuoto (non manteniamo routing table)
            # Però rispondiamo per essere "buoni cittadini"
            self._reply(tx, addr, {b"id": self.node_id, b"nodes": b""})

        elif q == b"get_peers":
            self.rx_get_peers += 1
            ih = args.get(b"info_hash")
            if isinstance(ih, bytes) and len(ih) == 20:
                # Il fatto che ci chiedano questo hash è un segnale che lo
                # cercano → potrebbero averlo o stare per averlo
                self.on_get_peers(ih, addr[0], addr[1])
            # Rispondiamo con un token e nodes/values vuoti
            token = os.urandom(8)
            self._reply(tx, addr, {
                b"id": self.node_id,
                b"token": token,
                b"nodes": b"",
            })

        elif q == b"announce_peer":
            self.rx_announce += 1
            ih = args.get(b"info_hash")
            port = args.get(b"port", 0)
            implied = args.get(b"implied_port", 0)
            if isinstance(ih, bytes) and len(ih) == 20:
                # implied_port=1 → usa la porta sorgente UDP invece del campo
                actual_port = addr[1] if implied else port
                if isinstance(actual_port, int) and 0 < actual_port < 65536:
                    self.on_announce(ih, addr[0], actual_port)
            self._reply(tx, addr, {b"id": self.node_id})

        elif q == b"sample_infohashes":
            # Non rispondiamo con sample veri (non ne teniamo traccia),
            # ma rispondiamo per non sembrare "morti"
            self._reply(tx, addr, {
                b"id": self.node_id,
                b"interval": 21600,  # 6 ore
                b"num": 0,
                b"samples": b"",
                b"nodes": b"",
            })

    # ── Gestione risposte alle nostre query ────────────────────────────────────

    def _handle_response(self, msg: dict, addr: tuple[str, int]):
        tx = msg.get(b"t", b"")
        pending = self._pending.pop(tx, None)
        # Non scartiamo la risposta anche se non era nostra:
        # alcuni nodi rispondono con nodes utili in qualunque caso

        r = msg.get(b"r", {})
        if not isinstance(r, dict):
            return

        # Se c'è "nodes" → è una risposta a find_node o get_peers
        nodes_blob = r.get(b"nodes")
        if isinstance(nodes_blob, bytes) and len(nodes_blob) >= 26:
            new_nodes = compact_node_decode(nodes_blob)
            if new_nodes:
                self.on_nodes(new_nodes)

        # Se c'è "values" → get_peers ha trovato peer per l'hash
        values = r.get(b"values")
        if values and pending and pending[0] == "get_peers":
            ih = pending[1]
            peers = compact_peer_decode(values)
            if peers:
                # Preferenza: on_values riceve l'hash + lista peer + sender DHT
                # (per cascade reward). Se non disponibile, fallback su on_announce.
                if self.on_values is not None:
                    self.on_values(ih, peers, addr[0], addr[1])
                else:
                    for ip, port in peers:
                        self.on_announce(ih, ip, port)

        # Se c'è "samples" → BEP51 ha funzionato!
        samples = r.get(b"samples")
        if isinstance(samples, bytes) and len(samples) >= 20:
            ihs = compact_infohashes_decode(samples)
            if ihs:
                self.rx_samples += len(ihs)
                self.on_sample(ihs, addr[0], addr[1])

    # ── Invio query in uscita ──────────────────────────────────────────────────

    def _next_tx(self) -> bytes:
        self._tx_counter = (self._tx_counter + 1) & 0xFFFF
        return self._tx_counter.to_bytes(2, "big")

    def _reply(self, tx: bytes, addr: tuple[str, int], r: dict):
        if not self.transport:
            return
        msg = {b"t": tx, b"y": b"r", b"r": r}
        try:
            self.transport.sendto(bencode(msg), addr)
        except OSError:
            pass

    def _send_query(self, addr: tuple[str, int], q: bytes, args: dict, tag: tuple[str, bytes]):
        if not self.transport:
            return
        tx = self._next_tx()
        self._pending[tx] = tag
        msg = {b"t": tx, b"y": b"q", b"q": q, b"a": args}
        try:
            self.transport.sendto(bencode(msg), addr)
            self.tx_queries += 1
        except OSError:
            self.errors += 1
            self._pending.pop(tx, None)

        # Limita la dimensione di _pending per evitare memory leak su risposte
        # mai ricevute. 1024 query in volo bastano e avanzano.
        if len(self._pending) > 1024:
            # Rimuovi un quarto delle entry più vecchie (ordine inserimento)
            for old_tx in list(self._pending.keys())[:256]:
                self._pending.pop(old_tx, None)

    def send_ping(self, addr: tuple[str, int]):
        self._send_query(addr, b"ping", {b"id": self.node_id}, ("ping", b""))

    def send_find_node(self, addr: tuple[str, int], target: bytes):
        self._send_query(
            addr, b"find_node",
            {b"id": self.node_id, b"target": target},
            ("find_node", target),
        )

    def send_get_peers(self, addr: tuple[str, int], info_hash: bytes):
        self._send_query(
            addr, b"get_peers",
            {b"id": self.node_id, b"info_hash": info_hash},
            ("get_peers", info_hash),
        )

    def send_sample_infohashes(self, addr: tuple[str, int], target: bytes):
        """BEP51: chiediamo al nodo gli ultimi infohash che ha visto."""
        self._send_query(
            addr, b"sample_infohashes",
            {b"id": self.node_id, b"target": target},
            ("sample_infohashes", target),
        )


# ── Setup nodo DHT ──────────────────────────────────────────────────────────────


async def start_dht_node(
    port: int,
    on_announce: Callable[[bytes, str, int], None],
    on_get_peers: Callable[[bytes, str, int], None],
    on_sample: Callable[[list[bytes], str, int], None],
    on_nodes: Callable[[list[tuple[bytes, str, int]]], None],
    on_values: Optional[Callable[[bytes, list[tuple[str, int]], str, int], None]] = None,
) -> tuple[DHTProtocol, asyncio.DatagramTransport]:
    """
    Avvia un nodo DHT su porta UDP `port`.
    on_values: opzionale callback per la risposta values di get_peers
              (con sender DHT per cascade reward).
    """
    node_id = load_or_create_node_id()
    log_info(f"🆔 NodeID: {node_id.hex()[:16]}...")

    loop = asyncio.get_running_loop()
    transport, protocol = await loop.create_datagram_endpoint(
        lambda: DHTProtocol(
            node_id, on_announce, on_get_peers, on_sample, on_nodes, on_values
        ),
        local_addr=("0.0.0.0", port),
        family=socket.AF_INET,
        allow_broadcast=False,
    )

    # Aumenta i buffer UDP del socket (rcvbuf) — riduce drop sotto raffiche
    sock = transport.get_extra_info("socket")
    if sock:
        try:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 8 * 1024 * 1024)
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, 1 * 1024 * 1024)
        except OSError:
            pass

    return protocol, transport


# ── Bootstrap loop ──────────────────────────────────────────────────────────────


async def bootstrap_loop(protocol: DHTProtocol, interval: int = 600):
    """
    Bootstrap iniziale + ricorrenza ogni `interval` secondi.
    Manda find_node verso bootstrap nodes con target = il nostro ID
    (così ottengono nodi vicini al nostro keyspace).
    """
    log_info("🚀 Bootstrap DHT...")
    while True:
        for host, port in BOOTSTRAP_NODES:
            try:
                # Risolvi DNS con timeout
                infos = await asyncio.wait_for(
                    asyncio.get_event_loop().getaddrinfo(
                        host, port, family=socket.AF_INET, type=socket.SOCK_DGRAM
                    ),
                    timeout=5,
                )
                for info in infos:
                    ip, port_resolved = info[4][:2]
                    protocol.send_find_node(
                        (ip, port_resolved), protocol.node_id
                    )
                    break  # un IP per host basta
            except (asyncio.TimeoutError, OSError, socket.gaierror):
                continue
        await asyncio.sleep(interval)


# ── Test diretto ────────────────────────────────────────────────────────────────


async def _test():
    """Test: avvia un nodo DHT e logga ogni evento per 30s."""
    counter = {"ann": 0, "gp": 0, "sample": 0, "nodes": 0}

    def on_ann(ih, ip, port):
        counter["ann"] += 1
        if counter["ann"] <= 5:
            print(f"  📢 announce: {ih.hex()[:12]}... da {ip}:{port}")

    def on_gp(ih, ip, port):
        counter["gp"] += 1

    def on_sample(ihs, ip, port):
        counter["sample"] += len(ihs)
        print(f"  🎯 BEP51 sample: {len(ihs)} hash da {ip}:{port}")

    def on_nodes(nodes):
        counter["nodes"] += len(nodes)

    protocol, transport = await start_dht_node(
        7881, on_ann, on_gp, on_sample, on_nodes
    )

    # Bootstrap in background
    bs_task = asyncio.create_task(bootstrap_loop(protocol))

    print("⏱  Test 30s...")
    for i in range(30):
        await asyncio.sleep(1)
        if i % 5 == 4:
            print(
                f"  [{i+1:2}s] ann={counter['ann']} gp={counter['gp']} "
                f"sample={counter['sample']} nodes_seen={counter['nodes']} "
                f"tx={protocol.tx_queries}"
            )

    bs_task.cancel()
    transport.close()


if __name__ == "__main__":
    asyncio.run(_test())
