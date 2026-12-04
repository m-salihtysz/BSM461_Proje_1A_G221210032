#!/usr/bin/env bash
# Rapor ve sunum PDF'i: pandoc + Edge (başsız). Kullanım (Git Bash): bash docs/pdf_uret.sh
set -e
cd "$(dirname "$0")"
EDGE="/c/Program Files (x86)/Microsoft/Edge/Application/msedge.exe"
AD=BSM461_Proje_1A_G221210032
url() { echo "file:///$(cygpath -m "$PWD/$1")"; }
pandoc rapor-taslak.md -f gfm -t html5 -s --embed-resources --metadata title="$AD" -c rapor.css -o _rapor.html 2>/dev/null
yaz() { "$EDGE" --headless --disable-gpu --no-pdf-header-footer --user-data-dir="$(cygpath -w "${TEMP:-/tmp}")\edge-pdf" --print-to-pdf="$(cygpath -w "$PWD/$2")" "$(url "$1")" >/dev/null 2>&1; }
yaz _rapor.html "$AD.pdf"
yaz sunum.html "${AD}_sunum.pdf"
rm -f _rapor.html
