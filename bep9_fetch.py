"""
bep9_fetch.py — risoluzione metadata diretta via BEP9 (ut_metadata extension).

Si connette via TCP all'indirizzo del peer e ottiene il nome del torrent
SENZA un client BitTorrent completo. Sequenza in 5 passi:

1. Handshake BitTorrent standard (68 byte) con extension bit settato (BEP10)
2. Extension handshake: dichiariamo {"m": {"ut_metadata": 1}}
3. Riceviamo l'ID che il peer ha assegnato a ut_metadata
4. Richiediamo {"msg_type": 0, "piece": N} per ogni piece dei metadati
5. Riassembliamo i piece e parsiamo il nome dal info dict bencoded

Performance attesa: ~200ms per peer raggiungibile, 6s timeout per peer NAT'd.
"""

import asyncio
import os
import struct
from typing import Optional


# ── Identità del client ─────────────────────────────────────────────────────────

# Peer ID standard: "-XY0001-" + 12 byte casuali
MY_PEER_ID = b"-PY0001-" + os.urandom(12)

# Bencoded payload del nostro extension handshake: {"m":{"ut_metadata":1}}
EXT_HANDSHAKE_PAYLOAD = b"d1:md11:ut_metadatai1eee"

# Bencoded request per il piece 0: {"msg_type":0,"piece":0}
REQ_PIECE_PREFIX = b"d8:msg_typei0e5:piecei"  # poi numero + "ee"


# ── Bencode minimale ──────────────────────────────────────────────────────────


def _bencode_int(n: int) -> bytes:
    return f"i{n}e".encode()


def _bencode_request(piece: int) -> bytes:
    """Costruisce {"msg_type": 0, "piece": <piece>}"""
    return f"d8:msg_typei0e5:piecei{piece}ee".encode()


def _bdecode(data: bytes) -> tuple:
    """
    Decoder bencode minimale. Ritorna (valore, byte_consumati).
    Solleva ValueError se il formato è errato.
    """
    return _bdec_at(data, 0)


def _bdec_at(data: bytes, pos: int) -> tuple:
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
                raise ValueError("dict key non-string")
            val, pos = _bdec_at(data, pos)
            result[key] = val
        if pos >= len(data):
            raise ValueError("dict non terminato")
        return result, pos + 1

    if c == b"l":
        result = []
        pos += 1
        while pos < len(data) and data[pos:pos + 1] != b"e":
            val, pos = _bdec_at(data, pos)
            result.append(val)
        if pos >= len(data):
            raise ValueError("list non terminata")
        return result, pos + 1

    # Stringa: "<lunghezza>:<bytes>"
    colon = data.index(b":", pos)
    length = int(data[pos:colon])
    end = colon + 1 + length
    if end > len(data):
        raise ValueError("stringa troncata")
    return data[colon + 1:end], end


# ── Protocollo wire ─────────────────────────────────────────────────────────────


async def _read_exact(reader: asyncio.StreamReader, n: int) -> bytes:
    """Legge esattamente n byte. Solleva asyncio.IncompleteReadError se EOF."""
    return await reader.readexactly(n)


async def _read_message(reader: asyncio.StreamReader) -> tuple[int, bytes]:
    """
    Legge un messaggio BitTorrent: <4 byte big-endian length><1 byte msg_id><payload>.
    Salta i keepalive (length=0). Ritorna (msg_id, payload).
    """
    while True:
        length_buf = await _read_exact(reader, 4)
        length = struct.unpack(">I", length_buf)[0]
        if length == 0:
            continue  # keepalive
        if length > (2 << 20):  # 2MB limit
            raise ValueError(f"messaggio troppo grande: {length}")
        msg = await _read_exact(reader, length)
        return msg[0], msg[1:]


async def _write_message(writer: asyncio.StreamWriter, msg_id: int, payload: bytes):
    length = 1 + len(payload)
    writer.write(struct.pack(">I", length) + bytes([msg_id]) + payload)
    await writer.drain()


# ── Fetch principale ────────────────────────────────────────────────────────────


async def fetch_metadata_name(
    info_hash: bytes,
    peer_ip: str,
    peer_port: int,
    dial_timeout: float = 3.0,
    fetch_timeout: float = 6.0,
) -> Optional[str]:
    """
    Si connette al peer e tenta di ottenere il nome del torrent via BEP9.

    Args:
        info_hash: 20 byte raw dell'infohash
        peer_ip:   "1.2.3.4"
        peer_port: int
        dial_timeout: timeout per la connessione TCP iniziale
        fetch_timeout: timeout totale per ottenere i metadati

    Returns:
        Il nome del torrent (str) se riesce, None altrimenti.
    """
    if len(info_hash) != 20:
        return None

    # Connessione con dial timeout separato
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection(peer_ip, peer_port),
            timeout=dial_timeout,
        )
    except (asyncio.TimeoutError, OSError, ConnectionError):
        return None

    try:
        # Tutto il resto sotto fetch_timeout
        return await asyncio.wait_for(
            _do_fetch(reader, writer, info_hash),
            timeout=fetch_timeout,
        )
    except (asyncio.TimeoutError, asyncio.IncompleteReadError,
            ConnectionError, OSError, ValueError):
        return None
    finally:
        writer.close()
        try:
            await writer.wait_closed()
        except (ConnectionError, OSError):
            pass


async def _do_fetch(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    info_hash: bytes,
) -> Optional[str]:
    # ── Handshake BitTorrent ───────────────────────────────────────────────────
    # Format: <1>protocol_len <19>"BitTorrent protocol" <8>reserved <20>infohash <20>peerid
    reserved = bytearray(8)
    reserved[5] = 0x10  # extension protocol bit (BEP10)
    handshake = (
        bytes([19])
        + b"BitTorrent protocol"
        + bytes(reserved)
        + info_hash
        + MY_PEER_ID
    )
    writer.write(handshake)
    await writer.drain()

    peer_hs = await _read_exact(reader, 68)
    if peer_hs[0] != 19 or peer_hs[1:20] != b"BitTorrent protocol":
        return None
    if not (peer_hs[25] & 0x10):
        return None  # peer non supporta extension protocol

    # ── Extension handshake (BEP10) ────────────────────────────────────────────
    # msg_id=20, ext_id=0, payload = bencoded dict
    await _write_message(writer, 20, bytes([0]) + EXT_HANDSHAKE_PAYLOAD)

    # ── Loop messaggi ──────────────────────────────────────────────────────────
    peer_ut_meta_id = 0
    request_sent = False
    pieces: dict[int, bytes] = {}
    total_size = 0

    while True:
        msg_id, payload = await _read_message(reader)

        if msg_id != 20 or len(payload) < 1:
            continue  # non è extension protocol

        ext_id = payload[0]
        data = payload[1:]

        if ext_id == 0 and not request_sent:
            # Risposta dell'extension handshake del peer
            try:
                hs_dict, _ = _bdecode(data)
            except ValueError:
                return None

            if not isinstance(hs_dict, dict):
                return None

            m_dict = hs_dict.get(b"m", {})
            if not isinstance(m_dict, dict):
                return None

            ut_meta = m_dict.get(b"ut_metadata", 0)
            if not isinstance(ut_meta, int) or ut_meta == 0:
                return None  # peer non supporta ut_metadata

            peer_ut_meta_id = ut_meta
            total_size = hs_dict.get(b"metadata_size", 0)
            if not isinstance(total_size, int):
                total_size = 0

            # Richiediamo il primo piece
            await _write_message(
                writer, 20,
                bytes([peer_ut_meta_id]) + _bencode_request(0),
            )
            request_sent = True
            continue

        if request_sent and ext_id == 1:
            # Risposta ut_metadata: header bencoded + raw piece data
            try:
                hdr_dict, hdr_len = _bdecode(data)
            except ValueError:
                continue

            if not isinstance(hdr_dict, dict):
                continue

            msg_type = hdr_dict.get(b"msg_type", -1)
            if msg_type == 2:
                return None  # rejected
            if msg_type != 1:
                continue  # non è "data"

            piece_idx = hdr_dict.get(b"piece", 0)
            piece_data = data[hdr_len:]
            pieces[piece_idx] = piece_data

            collected = sum(len(p) for p in pieces.values())

            # Se abbiamo abbastanza dati per il info dict completo
            if total_size == 0 or collected >= total_size:
                # Riassembla in ordine
                full = b""
                i = 0
                while i in pieces:
                    full += pieces[i]
                    i += 1
                if not full:
                    full = piece_data

                try:
                    info_dict, _ = _bdecode(full)
                except ValueError:
                    return None

                if not isinstance(info_dict, dict):
                    return None

                name = info_dict.get(b"name", b"")
                if not name:
                    return None

                # I nomi sono spesso UTF-8 ma possono essere encoding strani
                try:
                    return name.decode("utf-8")
                except UnicodeDecodeError:
                    return name.decode("utf-8", errors="replace")

            # Richiedi il prossimo piece
            await _write_message(
                writer, 20,
                bytes([peer_ut_meta_id]) + _bencode_request(piece_idx + 1),
            )


# ── Test rapido (eseguibile da CLI) ─────────────────────────────────────────────


async def _test():
    """Test di connessione BEP9 verso un peer noto."""
    import sys
    if len(sys.argv) != 4:
        print("Uso: python bep9_fetch.py <hex_infohash> <peer_ip> <peer_port>")
        return

    ih_hex, ip, port = sys.argv[1], sys.argv[2], int(sys.argv[3])
    info_hash = bytes.fromhex(ih_hex)

    name = await fetch_metadata_name(info_hash, ip, port)
    if name:
        print(f"✨ {name}")
    else:
        print("✗ risoluzione fallita")


if __name__ == "__main__":
    asyncio.run(_test())
