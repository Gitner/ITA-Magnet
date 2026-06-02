#!/usr/bin/env python3
"""
merge_dbs.py — fonde N database SQLite del crawler in uno solo essenziale.

Uso:
    python3 merge_dbs.py merged.db db1.db db2.db [db3.db ...]

Il database risultante contiene SOLO:
  - tabella `magnets` (id, name, hash UNIQUE, magnet)

I duplicati per hash vengono uniti (prima occorrenza vince).
La tabella `discoveries` (analitiche interne) NON viene importata: non è
mai stata letta dallo script, era solo telemetria di debug.

Schema-compatibile sia con la vecchia versione (`resolved_via`) che con
la nuova (`ip_source`). Funziona con DB di tutte le versioni del crawler.
"""

import os
import sqlite3
import sys


SCHEMA_OUT = """
CREATE TABLE IF NOT EXISTS magnets (
    id     INTEGER PRIMARY KEY AUTOINCREMENT,
    name   TEXT    NOT NULL,
    hash   TEXT    UNIQUE NOT NULL,
    magnet TEXT    NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_magnets_name ON magnets(name);
"""


def merge(out_path: str, sources: list[str]) -> None:
    if os.path.exists(out_path):
        print(f"❌ Output {out_path} esiste già — rimuovilo o usa altro nome")
        sys.exit(1)

    # Verifica esistenza sorgenti
    for s in sources:
        if not os.path.exists(s):
            print(f"❌ Sorgente {s} non trovata")
            sys.exit(1)

    out = sqlite3.connect(out_path)
    out.execute("PRAGMA journal_mode=WAL")
    out.execute("PRAGMA synchronous=NORMAL")
    for stmt in SCHEMA_OUT.strip().split(";"):
        s = stmt.strip()
        if s:
            out.execute(s)
    out.commit()

    total_imported = 0
    total_skipped = 0
    total_bad = 0

    for src in sources:
        size_mb = os.path.getsize(src) / 1024 / 1024
        print(f"📂 {src} ({size_mb:.1f} MB)")

        srcdb = sqlite3.connect(f"file:{src}?mode=ro", uri=True)
        try:
            rows = srcdb.execute(
                "SELECT name, hash, magnet FROM magnets"
            ).fetchall()
        except sqlite3.OperationalError as e:
            print(f"  ⚠️  Tabella magnets non leggibile: {e}")
            srcdb.close()
            continue
        srcdb.close()

        imported = 0
        skipped = 0
        bad = 0

        for name, h, magnet in rows:
            # Sanity check
            if not h or len(h) != 40 or not name or not magnet:
                bad += 1
                continue
            if "magnet:?xt=urn:btih:" not in magnet:
                bad += 1
                continue

            try:
                cur = out.execute(
                    "INSERT OR IGNORE INTO magnets(name, hash, magnet) VALUES (?, ?, ?)",
                    (name, h.lower(), magnet),
                )
                if cur.rowcount > 0:
                    imported += 1
                else:
                    skipped += 1
            except sqlite3.IntegrityError:
                skipped += 1

        out.commit()
        print(f"  ✅ importati: {imported:,}  ⊘ duplicati: {skipped:,}  "
              f"✗ scartati: {bad}")
        total_imported += imported
        total_skipped += skipped
        total_bad += bad

    final = out.execute("SELECT COUNT(*) FROM magnets").fetchone()[0]
    out.execute("VACUUM")
    out.close()

    print()
    print(f"📊 Riepilogo unione:")
    print(f"   Sorgenti elaborate:    {len(sources)}")
    print(f"   Importati totali:      {total_imported:,}")
    print(f"   Duplicati saltati:     {total_skipped:,}")
    print(f"   Record malformati:     {total_bad:,}")
    print(f"   DB finale: {final:,} magnet uniche")
    print(f"   File: {out_path} ({os.path.getsize(out_path)/1024/1024:.1f} MB)")


def main():
    if len(sys.argv) < 3:
        print(__doc__)
        sys.exit(1)
    out_path = sys.argv[1]
    sources = sys.argv[2:]
    merge(out_path, sources)


if __name__ == "__main__":
    main()
