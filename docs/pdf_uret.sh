#!/usr/bin/env bash
# Rapor ve sunum PDF'i üretici (macOS Google Chrome + Windows Edge uyumlu).
# Kullanım: bash docs/pdf_uret.sh
# `teslim` git etiketi varsa (yoksa HEAD) commit kimliğini rapor kapağına otomatik yazar.
set -e
cd "$(dirname "$0")"
AD=BSM461_Proje_1A_G221210032
COMMIT_HASH="$(git rev-parse --verify -q teslim 2>/dev/null || git rev-parse --verify -q HEAD 2>/dev/null || echo 'belirtilmedi')"

# Tarayıcı seçimi (macOS Chrome / Edge veya Windows Edge)
TARAYICI=""
for aday in \
  "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome" \
  "/Applications/Microsoft Edge.app/Contents/MacOS/Microsoft Edge" \
  "/c/Program Files (x86)/Microsoft/Edge/Application/msedge.exe" \
  "/c/Program Files/Microsoft/Edge/Application/msedge.exe" \
  "$(command -v google-chrome 2>/dev/null || true)" \
  "$(command -v chromium 2>/dev/null || true)"; do
  if [ -n "$aday" ] && [ -x "$aday" ]; then
    TARAYICI="$aday"
    break
  fi
done
if [ -z "$TARAYICI" ]; then
  echo "HATA: Başsız PDF üretimi için Google Chrome veya Microsoft Edge bulunamadı." >&2
  exit 1
fi

# Rapor Markdown -> HTML (pandoc varsa pandoc, yoksa yerleşik Python dönüştürücü)
# Windows: python3 çoğu zaman Microsoft Store kısayoludur ve çalışmaz → python
PY=python3; "$PY" -c "" 2>/dev/null || PY=python
"$PY" - "$COMMIT_HASH" "$AD" <<'PY'
import html, re, sys

commit_hash, title = sys.argv[1], sys.argv[2]
src = open("rapor-taslak.md", encoding="utf-8").read()
src = src.replace("*(`git rev-parse teslim`)*", f"`{commit_hash}`")
css = open("rapor.css", encoding="utf-8").read()

def inline(text):
    codes = []
    def save_code(m):
        codes.append(f"<code>{html.escape(m.group(1))}</code>")
        return f"\x00CODE{len(codes)-1}\x00"
    s = re.sub(r"`([^`]+)`", save_code, text)
    s = html.escape(s, quote=False)
    s = re.sub(r"!\[([^\]]*)\]\(([^)]+)\)", lambda m: f'<img src="{html.escape(m.group(2), True)}" alt="{html.escape(m.group(1), True)}">', s)
    s = re.sub(r"\[([^\]]+)\]\(([^)]+)\)", lambda m: f'<a href="{html.escape(m.group(2), True)}">{m.group(1)}</a>', s)
    s = re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", s)
    s = re.sub(r"(?<!\*)\*([^*]+)\*(?!\*)", r"<em>\1</em>", s)
    if 'href="' not in s and 'src="' not in s:
        s = re.sub(r"(https?://[^\s<)]+)", r'<a href="\1">\1</a>', s)
    for idx, c in enumerate(codes):
        s = s.replace(f"\x00CODE{idx}\x00", c)
    return s

lines = src.splitlines()
body = []
i = 0
while i < len(lines):
    line = lines[i]
    if not line.strip():
        i += 1
        continue
    if re.match(r"^---+\s*$", line):
        body.append("<hr>")
        i += 1
        continue
    m = re.match(r"^(#{1,4})\s+(.*)$", line)
    if m:
        lvl = len(m.group(1))
        body.append(f"<h{lvl}>{inline(m.group(2).strip())}</h{lvl}>")
        i += 1
        continue
    if line.lstrip().startswith(">"):
        q = []
        while i < len(lines) and lines[i].lstrip().startswith(">"):
            q.append(re.sub(r"^\s*>\s?", "", lines[i]))
            i += 1
        body.append(f"<blockquote><p>{inline(' '.join(q))}</p></blockquote>")
        continue
    if line.startswith("|"):
        tbl = []
        while i < len(lines) and lines[i].startswith("|"):
            tbl.append(lines[i])
            i += 1
        if len(tbl) >= 2:
            def split_row(r):
                cells = [c.strip() for c in r.strip().strip("|").split("|")]
                return cells
            hdr = split_row(tbl[0])
            rows = [split_row(r) for r in tbl[2:]]
            t = ["<table><thead><tr>" + "".join(f"<th>{inline(c)}</th>" for c in hdr) + "</tr></thead><tbody>"]
            for r in rows:
                if len(r) < len(hdr):
                    r += [""] * (len(hdr) - len(r))
                t.append("<tr>" + "".join(f"<td>{inline(c)}</td>" for c in r[:len(hdr)]) + "</tr>")
            t.append("</tbody></table>")
            body.append("".join(t))
        continue
    if re.match(r"^-\s+", line):
        items = []
        while i < len(lines) and (re.match(r"^-\s+", lines[i]) or (lines[i].startswith("  ") and items)):
            if re.match(r"^-\s+", lines[i]):
                items.append(re.sub(r"^-\s+", "", lines[i]))
            else:
                items[-1] += " " + lines[i].strip()
            i += 1
        body.append("<ul>" + "".join(f"<li>{inline(it)}</li>" for it in items) + "</ul>")
        continue
    if re.match(r"^\d+\.\s+", line):
        items = []
        while i < len(lines) and (re.match(r"^\d+\.\s+", lines[i]) or (lines[i].startswith("   ") and items)):
            if re.match(r"^\d+\.\s+", lines[i]):
                items.append(re.sub(r"^\d+\.\s+", "", lines[i]))
            else:
                items[-1] += " " + lines[i].strip()
            i += 1
        body.append("<ol>" + "".join(f"<li>{inline(it)}</li>" for it in items) + "</ol>")
        continue
    para = []
    while i < len(lines) and lines[i].strip() and not lines[i].startswith(("#", "|", ">", "---")) and not re.match(r"^(-\s+|\d+\.\s+)", lines[i]):
        para.append(lines[i])
        i += 1
    # Satır başında bağımsız görsel + altındaki başlık satırını koru
    if len(para) == 2 and para[0].startswith("![") and para[1].startswith("**Şekil"):
        body.append(f"<p>{inline(para[0])}</p><p>{inline(para[1])}</p>")
    else:
        body.append(f"<p>{inline(' '.join(para))}</p>")

doc = f"""<!doctype html>
<html lang="tr">
<head>
<meta charset="utf-8">
<title>{html.escape(title)}</title>
<style>
{css}
</style>
</head>
<body>
{chr(10).join(body)}
</body>
</html>
"""
open("_rapor.html", "w", encoding="utf-8").write(doc)
PY

url() {
  if command -v cygpath >/dev/null 2>&1; then
    echo "file:///$(cygpath -m "$PWD/$1")"
  else
    echo "file://$PWD/$1"
  fi
}

out_path() {
  if command -v cygpath >/dev/null 2>&1; then
    cygpath -w "$PWD/$1"
  else
    echo "$PWD/$1"
  fi
}

USER_DIR="${TMPDIR:-/tmp}/bsm461-chrome-pdf-$$"
yaz() {
  "$TARAYICI" --headless --disable-gpu --no-pdf-header-footer --user-data-dir="$USER_DIR" --print-to-pdf="$(out_path "$2")" "$(url "$1")" >/dev/null 2>&1
}

yaz _rapor.html "$AD.pdf"
yaz sunum.html "${AD}_sunum.pdf"
rm -rf _rapor.html "$USER_DIR"
echo "Üretildi: docs/$AD.pdf ve docs/${AD}_sunum.pdf (commit: $COMMIT_HASH)"
