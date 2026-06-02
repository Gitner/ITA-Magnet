# DHT Crawler ITA

Crawler DHT BitTorrent specializzato nella scoperta di torrent italiani.
Sistema di apprendimento per rinforzo a 5 popolazioni separate. Pensato
per girare 24/7 in modalità daemon su hardware embedded a basso consumo
(testato su TV box ARM con 1GB RAM).

## Come funziona

Il sistema mantiene 5 Q-store distinti, ciascuno apprende un comportamento
diverso:

```
DHT NODES        Mittenti BEP51, rispondenti get_peers/find_node
                 Sono CARTELLI INDICATORI: non hanno i torrent
                 ma sanno dove trovarli.

SEED PEERS       Rispondenti BEP9 (TCP)
                 Sono DESTINAZIONI: hanno fisicamente i torrent.
                 Distinti dai DHT nodes (entità diverse).

HASHES           Infohash dei torrent
                 Premiato se risolvibile + extra se ITA.

SUBNETS          /24 dei seed peers
                 Identifica seedbox e provider (TIM, Fastweb, Aruba...)

DHT_SUBNETS      /24 dei DHT nodes
```

I Q-score crescono con dampening logaritmico (no saturazione) e includono
un bonus +20% recency per i risultati degli ultimi 10 minuti. Le entità
che hanno portato a torrent ITA confermati vengono marcate come "producer"
in modo permanente.

## Meta-supervisor (giudizio sui rate aggregati)

Sopra al sistema RL "per-entità" c'è un meta-supervisor che giudica la
**salute aggregata** del sistema. Misura ogni 60s **sette dimensioni**:

**Throughput (volume)**
- `discovered/s` — nuovi hash scoperti per secondo
- `fast_ok/s` — risoluzioni BEP9 riuscite per secondo
- `ITA/h` — magnet italiani salvati per ora

**Efficienza (qualità per unità di sforzo)**
- `values_efficiency` — values_received / get_peers_sent
  (quanti get_peers tornano con peer reali)
- `resolve_efficiency` — fast_ok / fast_tried
  (quante connessioni BEP9 vanno a buon fine)
- `novelty_ratio` — 1 − dupes/sample_received
  (quanti sample BEP51 portano hash nuovi vs duplicati)

**ROI**
- `ita_per_mquery` — ITA / (get_peers_sent / 1M)
  (rendimento complessivo dello sforzo speso)

### Baseline robusta

Non è il picco massimo (che sarebbe irraggiungibile), ma il **75° percentile**
delle ultime 20 finestre. Si aggiorna solo dopo 5 minuti di warmup per evitare
valori falsati dei primi minuti.

### State machine a 4 stati

```
NORMAL  : tutto bene, parametri default

PROBING : leggero calo (worst_ratio < 85% del p75 ma stabile)
          → epsilon → 0.25, tick × 1.3 (boost moderato)

PANIC   : forte calo (< 60%) o discesa rilevata (trend < -5%)
          → epsilon → 0.50, tick × 1.8 (max)
          → forza purge se frontier top-saturata (>90%)

PLATEAU : panic > 10 min senza recupero
          → accetta il limite, ricalibra baseline alla mediana corrente
          → epsilon → 0.30, tick × 1.3 (mid-level)
          → non spreca risorse inseguendo un picco irraggiungibile
```

### Adattamento al DHT saturo

Se il `novelty_ratio` scende sotto 15% (>85% dei sample sono hash già visti,
DHT esaurito di novità), il sistema **rallenta** lo sampling (tick × 0.7)
per non sprecare risorse. Solo quando non è in panic.

### Scaling resource-aware (le "manopole hard")

Il sistema misura ad ogni tick la saturazione delle risorse fisiche:

- `ram_used_pct` — RAM occupata rispetto al totale
- `queue_pct` — riempimento della resolve queue
- `cpu_temp` — temperatura CPU (per evitare throttling su ARM)

Stato `has_headroom` (tutte sotto soglie comode) o `saturated`
(qualcuna oltre soglia critica) determina **come spingere o rallentare**:

```
SATURATED → scale DOWN
            workers -100, fanout -2, BEP9 timeout +0.5s
            (riduce pressione su rete/RAM/queue)

NORMAL + has_headroom → scale UP
            workers +100, fanout +2, BEP9 timeout -0.5s
            (usa risorse libere per spingere throughput)

PANIC + has_headroom → scale UP più aggressivo
            il collo di bottiglia NON è la macchina,
            servono più parallelismo e più fanout

PLATEAU → no scaling (livello accettato, mantieni)
```

I parametri hard scalano nei range:

| Manopola | Min | Max | Step |
|---|---|---|---|
| workers (BEP9 paralleli) | 200 | 1500 | ±100 |
| fanout (get_peers per sample) | 4 | 24 | ±2 |
| BEP9 timeout (sec) | 3.0 | 6.0 | ±0.25/+0.5 |
| sampling_batch (nodi per tick) | 30 | 200 | proporzionale a workers |

`sampling_batch` è critico: senza questo lo scaling dei worker provoca
**starvation** (1300 worker affamati con queue vuota). Si scala automaticamente
a `workers / 10` per garantire abbastanza volume in input.

I worker vengono aggiunti/rimossi dal pool asincrono in modo sicuro
(no respawn completo, niente perdita di task in-flight).

## Nota sulla rete

Le performance del crawler dipendono fortemente dal path di rete. Su un
IP pubblico vero il ratio `values_received / get_peers_sent` si attesta
sul 30-55%. Dietro CGNAT (Carrier-Grade NAT del provider) le risposte UDP
vengono droppate sistematicamente e il ratio crolla al 3-10%, con
conseguente calo drastico di discovered/s e ITA/h.

Questo è un limite del path di rete, non del software: nessun accorgimento
applicativo lo aggira davvero (provati e rimossi: keep-alive UDP, riduzione
fanout NAT-aware — il NAT del provider li ignora). L'unica soluzione reale
è esporre il crawler su un IP pubblico, ad esempio tunnellando tramite
WireGuard verso un VPS economico con IPv4 pubblico (~3-5€/mese), oppure
usando IPv6 se il provider lo fornisce end-to-end.

### Visibilità nell'UI

Tab `📡 Live`:
- Card `🧭 Meta state`: NORMAL / PROBING / PANIC / PLATEAU
- Contatori transizioni: panic / probe / recover / plateau / purge
- Parametri soft: epsilon e tick multiplier
- **Manopole hard**: `⚙️ Workers`, `⚙️ Fanout · BEP9 t/o`
- **Sensori**: `📊 RAM · Queue` con colore (verde headroom, ambra in mezzo,
  rosso saturato)

Pannello "SENSORI" sotto i rate principali mostra tutte le 7 dimensioni
con valori attuali, baseline (p75), e frecce di trend (↑ ↓ → ·).

## Flusso operativo

```
BEP5 announce_peer
  → peer P annuncia hash H → resolve queue (priorità per Q-score)

BEP51 sample_infohashes da nodo X
  → memorizza X come "origine" di ogni hash rivelato
  → get_peers verso 8 top DHT nodes per ogni hash

values (risposta a get_peers) → on_values:
  → tutti i peer P1, P2, ... entrano nella resolve queue
  → reward al sender DHT che ce li ha indicati

BEP9 fetch metadata sui peer reali
  → success: reward_seed_resolved (cascade su seed, hash, subnet)
  → ITA confermato: cascade speciale (+50 seed, +30 hash, +20 subnet,
    +30 DHT origin) e marcatura producer permanente

Seed follow ogni 5 min:
  → get_peers DHT verso 30 producer ITA noti
  → usando 5 hash ITA random come "esca"
  → le risposte values entrano nel flusso normale
```

## Installazione

### Sviluppo (Mac/Linux)

```bash
cd dht-crawler-py
pip install -r requirements.txt
python3 crawler.py
```

### Production come servizio systemd (Debian — es. Lenovo M93p)

Installazione automatica con lo script incluso:

```bash
scp -r dht-crawler-py utente@HOST:~/
ssh utente@HOST
cd dht-crawler-py
sudo ./install.sh
```

Lo script crea un utente di sistema dedicato (`dhtcrawler`), copia il
progetto in `/opt/dht-crawler`, prepara un virtualenv isolato con
`aiosqlite`, installa e avvia il servizio. Il log è ridotto ai soli
errori critici (`LOG_LEVEL=errors`).

Disinstallazione: `sudo ./install.sh --uninstall`.

### Production su TV box (Bqeel Y1 ARM64 / Banana Pi Pro Alpine)

```bash
scp -r -c aes128-gcm@openssh.com -o Compression=no \
    dht-crawler-py utente@IP:~/
ssh utente@IP
pip3 install --break-system-packages aiosqlite
cd ~/dht-crawler-py
python3 crawler.py --silent     # solo errori, oppure --quiet per ITA+eventi
```

## Configurazione

| CLI flag         | Env             | Default                    |
|------------------|-----------------|----------------------------|
| `--dht-ports`    | `DHT_PORTS`     | `7881,7882,7883,7884,7885` |
| `--web-port`     | `WEB_PORT`      | `8080`                     |
| `--no-web`       | `NO_WEB=1`      | (web abilitato)            |
| `--db`           | `DB_PATH`       | `ita_magnets.db`           |
| `--fast-workers` | `FAST_WORKERS`  | `300` (scala auto a 1500)  |
| `--quiet`        | `QUIET=1`       | log: ITA + eventi + errori |
| `--silent`       | `SILENT=1`      | log: solo errori critici   |
| `--log-level`    | `LOG_LEVEL`     | `normal`\|`quiet`\|`errors` |

Il livello di log vale per tutto l'output (crawler, geoip, dht, sampler):
- `normal` — banner, stato, eventi, ITA trovati, errori
- `quiet` — ITA trovati, eventi del meta-supervisor, errori
- `errors` — solo errori critici (consigliato per il demone)

## Systemd service

Il file `dht-crawler.service` è un template (i segnaposto `__INSTALL_DIR__`
e `__RUN_USER__` vengono sostituiti da `install.sh`). Caratteristiche:

- `LOG_LEVEL=errors` — log ridotto ai soli errori
- Riavvio automatico con backoff (`Restart=on-failure`, anti crash-loop)
- Limiti risorse: `MemoryHigh=512M`, `MemoryMax=1G` (il meta-supervisor
  scala i workers fino a 1500; sul M93p Intel l'uso reale resta sotto i
  400 MB, ma 1 GB è un tetto di sicurezza)
- Hardening: `ProtectSystem=strict`, `NoNewPrivileges`, `PrivateTmp`,
  `ReadWritePaths` limitato alla sola directory del progetto
- `LimitNOFILE=65536` per le numerose connessioni asyncio simultanee

```bash
# Comandi utili dopo l'installazione
sudo systemctl status dht-crawler
journalctl -u dht-crawler -f          # log live (solo errori in modalità errors)
sudo systemctl restart dht-crawler

# Cambiare livello di log senza modificare il template:
sudo systemctl edit dht-crawler
# e aggiungere:
#   [Service]
#   Environment=LOG_LEVEL=quiet
```

## Output secondo il livello di log

In `--silent` (demone) il log resta vuoto finché non si verifica un errore:
systemd registra comunque l'orario di avvio del servizio, quindi non si
perde l'informazione di quando è partito.

In `--quiet` si vedono gli ITA trovati e gli eventi del meta-supervisor:

```
🚀 DHT crawler ITA (PID 12345) — quiet
✨ [ITA] Stranger.Things.S04.ITA.1080p
⚠️  PANIC: 55% del best (trend -8.2%/finestra)
⚙️  Scaling [up]: workers 300→400 · BEP9 t/o 4.0→3.8s · batch 40
✨ [ITA] Dune.Part.Two.2024.iTALiAN.BDRip
```

Per le statistiche complete in tempo reale, usa la web UI sulla porta 8080.

## Web UI

Apri http://localhost:8080 e digita `about:debug` nel campo di ricerca
per attivare 6 tab di analisi:

- **📡 Live**: counter real-time, ITA/h, modalità, stats principali
- **🪣 Funnel**: 9 stage di conversione (discovered → ITA)
- **📊 Buckets**: distribuzione Q-score frontier + reward system
- **🧠 Q-Top**: top 20 di seed peer, DHT nodes, e subnet
- **🏆 Producers**: entità che hanno portato a ITA confermati
- **⚙️ Runtime**: temp CPU, RAM, sample stats

Esportazione completa snapshot via il pulsante "📥 Export JSON" nel
banner dei tab.

## Architettura del progetto

```
dht-crawler-py/
├── crawler.py        ← orchestrator (~620 righe)
├── dht_node.py       ← BEP5 + BEP51 (~530 righe)
├── bep9_fetch.py     ← risoluzione metadata diretta (~330 righe)
├── geoip.py          ← IT-static lookup minimale (~135 righe)
├── rewards.py        ← sistema RL 5-popolazioni (~410 righe)
├── sampler.py        ← esplorazione reward-driven (~270 righe)
├── web_server.py     ← HTTP + UI HTML embedded (~810 righe)
├── merge_dbs.py      ← tool per fondere N DB in uno
├── requirements.txt
└── README.md
```

Una sola dipendenza esterna: `aiosqlite`.

## Schema del database

Il DB contiene una sola tabella:

```sql
CREATE TABLE magnets (
    id     INTEGER PRIMARY KEY AUTOINCREMENT,
    name   TEXT    NOT NULL,
    hash   TEXT    UNIQUE NOT NULL,
    magnet TEXT    NOT NULL
);
CREATE INDEX idx_magnets_name ON magnets(name);
```

Tutto qui. Lo script non legge altre tabelle a runtime, e la web UI cerca
solo qui dentro.

## Fusione di più database

Se hai accumulato più DB da run diverse, lo strumento `merge_dbs.py` li
fonde in uno solo essenziale, deduplicando per hash. Funziona anche con
DB di vecchie versioni del crawler (ignora le tabelle di analitiche che
non servono più).

```bash
python3 merge_dbs.py merged.db db1.db db2.db [db3.db ...]
```

Output:
```
📂 db1.db (2.4 MB)
  ✅ importati: 1,315  ⊘ duplicati: 0  ✗ scartati: 0
📂 db2.db (10.3 MB)
  ✅ importati: 217  ⊘ duplicati: 5  ✗ scartati: 0

📊 Riepilogo unione:
   DB finale: 1,532 magnet uniche
   File: merged.db (0.6 MB)
```

## Performance attese

Su TV box ARM (Bqeel Y1, 1GB RAM):

| Metrica | Valore osservato |
|---|---|
| RAM stabile | ~150 MB (15-20% del totale) |
| CPU temp | ~50°C costanti |
| Risoluzione BEP9 | 3-5% success rate |
| ITA su tentativi IP italiani | ~12% (140x sopra baseline globale) |
| ITA unici/h sostenuti | 15-20 |
| Producer ITA appresi in 12h | ~300 seed + 170 DHT + 260 subnet |

## Note operative

- Lo schema attuale (solo `magnets`) è incompatibile con DB delle vecchie
  versioni che avevano anche la tabella `discoveries`. Usa `merge_dbs.py`
  per migrare i vecchi DB nel nuovo schema essenziale.
- `node_id.bin` è il NodeID DHT persistente (cancellalo per ripartire pulito)
- `italian_ips.csv` è cache del CSV nirsoft (re-download ogni 30 giorni)
- NON eseguire versioni diverse del crawler in parallelo sullo stesso DB
- I primi 30 minuti il sistema "scalda" i Q-score; performance migliore
  emerge dopo 1-2 ore

## Limite teorico del DHT pubblico

I torrent italiani sono ~0.08% del totale BitTorrent globale. Su un DHT
pubblico mondiale, ~15-20 ITA unici/h è probabilmente vicino al limite
osservabile. Per andare oltre servono canali fuori dal DHT (scraping di
siti italiani, RSS di gruppi rilasciatori, tracker privati) — quello
sarebbe un progetto diverso.
