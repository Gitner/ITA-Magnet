# Changelog

## 1.0 — Release (giugno 2026)

Prima versione release consolidata, validata sul campo: **~40 magnet ITA/ora**
su connessione con IP pubblico (Lenovo M93p, Debian).

### Architettura finale

Il crawler indicizza magnet link di contenuti italiani tramite la DHT
BitTorrent, senza scaricare i file. Pipeline:

```
BEP51 sample  →  hash freschi dai nodi DHT
     ↓
get_peers (fanout 8 verso top DHT nodes)
     ↓
on_values  →  peer reali (i veri seed)
     ↓
BEP9 fetch metadata  →  nome del torrent  →  filtro ITA  →  DB
```

Sopra: sistema RL a 5 popolazioni (dht_nodes, seed_peers, hashes, subnets,
dht_subnets) con Q-score a crescita logaritmica, producer ITA marcati in
modo permanente, e cascade reward sulla catena di scoperta.

Sopra ancora: meta-supervisor che misura 7 metriche aggregate e scala
dinamicamente workers (200-1500), BEP9 timeout (3-6s) e sampling batch
in base alle risorse disponibili. State machine normal/probing/panic/plateau.

### Performance misurate

| Ambiente | ITA/h | values/get_peers | Note |
|---|---|---|---|
| IP pubblico (M93p) | ~40 (picco 60) | ~5% | obiettivo raggiunto |
| CGNAT (TV box ARM) | ~4 | ~6% schiacciato | limite di rete |

La differenza non è il software ma il **path di rete**: dietro CGNAT le
risposte UDP vengono droppate. Soluzione: IP pubblico (diretto, IPv6, o
tunnel WireGuard verso VPS).

### Cosa è stato provato e RIMOSSO

Nel corso dello sviluppo sono state tentate e scartate diverse strade,
documentate qui per non ripeterle:

- **Client BitTorrent completo (Go, anacrolix/torrent)**: overhead e memory
  leak, OOM ogni ~3h. Abbandonato in favore di asyncio puro.
- **RL a popolazione singola**: cold-start irrecuperabile (0 ITA). Risolto
  con la bipopolazione DHT-nodes vs seed-peers.
- **BEP9 diretto sui sender DHT**: 99.7% timeout (i mittenti dei sample non
  sono i seed). Risolto con get_peers → on_values.
- **Workaround anti-CGNAT** (keep-alive UDP, fanout NAT-aware, NAT health
  detection): inefficaci, il NAT del provider li ignora. Rimossi del tutto.
- **Tabella `discoveries`**: telemetria mai letta a runtime. Rimossa, schema
  DB ridotto alla sola tabella `magnets`.
- **BEP9 timeout < 3s**: scarta peer onesti ma lenti. Minimo fissato a 3s.

### Cosa è ESSENZIALE (validato dai dati)

- Bipopolazione DHT/seed — la svolta architetturale
- get_peers → on_values → BEP9 sui peer reali (16× resa rispetto al diretto)
- Producer marking permanente — fonte del picco di 60 ITA/h
- Cascade reward — accelera la convergenza
- Meta-supervisor + scaling — differenza tra 13 e 40 ITA/h sulla stessa macchina
- Plateau detection — evita sprechi inseguendo picchi irraggiungibili

### Deploy

- `install.sh` — installer systemd automatico per Debian
- `dht-crawler.service` — unit con hardening, riavvio automatico, limiti risorse
- Log a 3 livelli: `normal` / `quiet` / `errors` (default demone: `errors`)
- `merge_dbs.py` — fusione di più DB accumulati in uno essenziale
