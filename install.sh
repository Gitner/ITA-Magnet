#!/usr/bin/env bash
#
# install.sh — installa il DHT crawler ITA come servizio systemd su Debian.
# Testato su Debian 12 (bookworm) x86_64, pensato per Lenovo M93p e simili.
#
# Cosa fa:
#   1. Crea un utente di sistema dedicato (dhtcrawler)
#   2. Copia il progetto in /opt/dht-crawler
#   3. Crea un virtualenv isolato e installa aiosqlite
#   4. Installa, abilita e avvia il servizio systemd
#
# Log ridotto ai soli errori (LOG_LEVEL=errors nel service).
#
# Uso:
#   sudo ./install.sh
#
# Disinstallazione:
#   sudo ./install.sh --uninstall

set -euo pipefail

# ── Configurazione (personalizzabile) ──────────────────────────────────────
INSTALL_DIR="/opt/dht-crawler"
RUN_USER="dhtcrawler"
SERVICE_NAME="dht-crawler"
SERVICE_FILE="/etc/systemd/system/${SERVICE_NAME}.service"

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

# ── Helper ──────────────────────────────────────────────────────────────────
c_green() { printf '\033[0;32m%s\033[0m\n' "$1"; }
c_red()   { printf '\033[0;31m%s\033[0m\n' "$1"; }
c_blue()  { printf '\033[0;34m%s\033[0m\n' "$1"; }

require_root() {
    if [[ $EUID -ne 0 ]]; then
        c_red "❌ Questo script va eseguito come root (usa: sudo $0)"
        exit 1
    fi
}

# ── Disinstallazione ────────────────────────────────────────────────────────
if [[ "${1:-}" == "--uninstall" ]]; then
    require_root
    c_blue "🗑  Disinstallazione ${SERVICE_NAME}..."
    systemctl stop "${SERVICE_NAME}" 2>/dev/null || true
    systemctl disable "${SERVICE_NAME}" 2>/dev/null || true
    rm -f "${SERVICE_FILE}"
    systemctl daemon-reload
    echo
    c_green "✅ Servizio rimosso."
    echo "   La directory ${INSTALL_DIR} (con il database) NON è stata toccata."
    echo "   Per rimuovere anche quella:  sudo rm -rf ${INSTALL_DIR}"
    echo "   Per rimuovere l'utente:      sudo userdel ${RUN_USER}"
    exit 0
fi

# ── Installazione ─────────────────────────────────────────────────────────
require_root

c_blue "🔧 Installazione DHT crawler ITA come servizio systemd"
echo "   Directory:  ${INSTALL_DIR}"
echo "   Utente:     ${RUN_USER}"
echo "   Servizio:   ${SERVICE_NAME}"
echo

# 1. Dipendenze di sistema
c_blue "[1/6] Verifica dipendenze di sistema..."
MISSING=()
command -v python3 >/dev/null 2>&1 || MISSING+=("python3")
python3 -c "import venv" 2>/dev/null || MISSING+=("python3-venv")
if [[ ${#MISSING[@]} -gt 0 ]]; then
    echo "   Installo: ${MISSING[*]}"
    apt-get update -qq
    apt-get install -y "${MISSING[@]}"
fi
PYVER="$(python3 --version 2>&1)"
echo "   ${PYVER}"

# 2. Utente di sistema dedicato
c_blue "[2/6] Utente di sistema..."
if id "${RUN_USER}" >/dev/null 2>&1; then
    echo "   Utente ${RUN_USER} già esistente."
else
    # Utente di sistema senza shell di login e senza home dedicata
    useradd --system --no-create-home --shell /usr/sbin/nologin "${RUN_USER}"
    echo "   Creato utente di sistema ${RUN_USER}."
fi

# 3. Copia dei file del progetto
c_blue "[3/6] Copia file in ${INSTALL_DIR}..."
mkdir -p "${INSTALL_DIR}"
# Copia i sorgenti Python, requirements e README. NON sovrascrive il DB
# esistente (rsync con --ignore-existing solo per i .db).
for f in *.py requirements.txt README.md; do
    if [[ -f "${SCRIPT_DIR}/${f}" ]]; then
        cp "${SCRIPT_DIR}/${f}" "${INSTALL_DIR}/"
    fi
done
# Se c'è un DB nella cartella sorgente e non in destinazione, lo porto.
if [[ -f "${SCRIPT_DIR}/ita_magnets.db" && ! -f "${INSTALL_DIR}/ita_magnets.db" ]]; then
    cp "${SCRIPT_DIR}/ita_magnets.db" "${INSTALL_DIR}/"
    echo "   Database iniziale copiato."
fi
echo "   File copiati."

# 4. Virtualenv isolato
c_blue "[4/6] Virtualenv + dipendenze Python..."
if [[ ! -d "${INSTALL_DIR}/venv" ]]; then
    python3 -m venv "${INSTALL_DIR}/venv"
fi
"${INSTALL_DIR}/venv/bin/pip" install --quiet --upgrade pip
"${INSTALL_DIR}/venv/bin/pip" install --quiet -r "${INSTALL_DIR}/requirements.txt"
echo "   aiosqlite installato nel venv."

# 5. Permessi
c_blue "[5/6] Permessi..."
chown -R "${RUN_USER}:${RUN_USER}" "${INSTALL_DIR}"
chmod 750 "${INSTALL_DIR}"
echo "   Owner: ${RUN_USER}"

# 6. Service file systemd
c_blue "[6/6] Installazione servizio systemd..."
if [[ ! -f "${SCRIPT_DIR}/dht-crawler.service" ]]; then
    c_red "❌ Template dht-crawler.service non trovato in ${SCRIPT_DIR}"
    exit 1
fi
# Sostituisce i segnaposto nel template
sed -e "s|__INSTALL_DIR__|${INSTALL_DIR}|g" \
    -e "s|__RUN_USER__|${RUN_USER}|g" \
    "${SCRIPT_DIR}/dht-crawler.service" > "${SERVICE_FILE}"
chmod 644 "${SERVICE_FILE}"
systemctl daemon-reload
systemctl enable "${SERVICE_NAME}"
systemctl restart "${SERVICE_NAME}"

# Verifica avvio
sleep 2
echo
if systemctl is-active --quiet "${SERVICE_NAME}"; then
    c_green "✅ Servizio ${SERVICE_NAME} avviato e attivo."
else
    c_red "⚠️  Il servizio non risulta attivo. Controlla i log:"
    echo "      journalctl -u ${SERVICE_NAME} -n 50 --no-pager"
fi

echo
c_blue "── Comandi utili ───────────────────────────────────────────────"
echo "  Stato:        sudo systemctl status ${SERVICE_NAME}"
echo "  Log (live):   journalctl -u ${SERVICE_NAME} -f"
echo "                (con LOG_LEVEL=errors vedrai SOLO errori critici)"
echo "  Stop:         sudo systemctl stop ${SERVICE_NAME}"
echo "  Restart:      sudo systemctl restart ${SERVICE_NAME}"
echo "  Disabilita:   sudo systemctl disable ${SERVICE_NAME}"
echo "  Web UI:       http://$(hostname -I 2>/dev/null | awk '{print $1}'):8080"
echo
echo "  Per cambiare il livello di log, modifica LOG_LEVEL nel service:"
echo "    sudo systemctl edit ${SERVICE_NAME}   (override)"
echo "    valori: errors (default) | quiet | normal"
echo
c_green "Fatto."
