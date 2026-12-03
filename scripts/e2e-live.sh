#!/usr/bin/env bash
set -euo pipefail

URL="http://127.0.0.1:9999"
MOUNT=""
DECODE_SECS=2

while [[ $# -gt 0 ]]; do
    case "$1" in
        -u|--url) URL="$2"; shift 2 ;;
        -m|--mount) MOUNT="$2"; shift 2 ;;
        --decode-secs) DECODE_SECS="$2"; shift 2 ;;
        -h|--help)
            echo "Usage: $0 [--url http://127.0.0.1:9999] [--mount X:|/mnt/realdebrid] [--decode-secs 2]"
            exit 0
            ;;
        *) echo "Unknown arg: $1" >&2; exit 2 ;;
    esac
done

echo "=== rd-dav Live E2E Smoke Test ==="

echo "[1/6] Checking /health & /http/version.txt..."
health=$(curl -fsS --max-time 5 "$URL/health" | tr -d '\r\n')
[[ "$health" == "ok" ]] || { echo "FAIL: /health returned '$health'" >&2; exit 1; }
ver=$(curl -fsS --max-time 5 "$URL/http/version.txt" | tr -d '\r\n')
echo "  OK: $ver"

echo "[2/6] Checking /status..."
status_json=$(curl -fsS --max-time 5 "$URL/status")
if command -v jq >/dev/null 2>&1; then
    providers=$(echo "$status_json" | jq -r '.providers | join(",")')
    torrents=$(echo "$status_json" | jq -r '.torrents')
    links=$(echo "$status_json" | jq -r '.links')
    cached=$(echo "$status_json" | jq -r '.cached_links')
    cooldowns=$(echo "$status_json" | jq -r '.starved_cooldowns')
    echo "  providers=$providers torrents=$torrents links=$links cached=$cached cooldowns=$cooldowns"
    if [[ "$torrents" -eq 0 && "$links" -eq 0 ]]; then
        echo "FAIL: No torrents or links loaded yet" >&2
        exit 1
    fi
else
    echo "  $status_json"
fi

echo "[3/6] Checking /dav/ and /infuse/ PROPFIND..."
dav_code=$(curl -sS -o /dev/null -w "%{http_code}" -X PROPFIND -H "Depth: 1" "$URL/dav/")
inf_code=$(curl -sS -o /dev/null -w "%{http_code}" -X PROPFIND -H "Depth: 1" "$URL/infuse/")
if [[ "$dav_code" != "207" || "$inf_code" != "207" ]]; then
    echo "FAIL: PROPFIND /dav/=$dav_code /infuse/=$inf_code" >&2
    exit 1
fi
echo "  OK: /dav/=$dav_code, /infuse/=$inf_code"

if [[ -z "$MOUNT" ]]; then
    echo "[4/6] Skipping mount checks (pass --mount to enable)"
    echo "=== LIVE E2E PASSED (HTTP-only) ==="
    exit 0
fi

MOUNT_CLEAN="${MOUNT%/}"
MOUNT_CLEAN="${MOUNT_CLEAN%\\}"

echo "[4/6] Checking mount root $MOUNT_CLEAN..."
for expected in torrents links anime shows movies; do
    if [[ ! -d "$MOUNT_CLEAN/$expected" ]]; then
        echo "FAIL: Missing root dir '$expected' in $MOUNT_CLEAN" >&2
        exit 1
    fi
done
echo "  OK: anime, links, movies, shows, torrents"

echo "[5/6] Finding a playable video under torrents/..."
sample_file=$(find "$MOUNT_CLEAN/torrents" -maxdepth 2 -type f \( -iname '*.mp4' -o -iname '*.mkv' -o -iname '*.avi' -o -iname '*.mov' -o -iname '*.webm' \) | head -n 1 || true)
if [[ -z "$sample_file" ]]; then
    echo "FAIL: No video file found under $MOUNT_CLEAN/torrents" >&2
    exit 1
fi
echo "  Selected: $(basename "$sample_file")"

echo "[6/6] Verifying /strm/ HEAD and decoding ${DECODE_SECS}s of video..."
rel="${sample_file#"$MOUNT_CLEAN"/}"
encoded_rel=$(printf '%s' "$rel" | MSYS_NO_PATHCONV=1 jq -sRr 'split("/") | map(@uri) | join("/")' | tr -d '\r\n')
strm_url=$(curl -fsS --max-time 5 "$URL/strm-file/${encoded_rel}.strm" | tr -d '\r\n')
head_code=$(curl -sS -I -o /dev/null -w "%{http_code}" "$strm_url")
if [[ "$head_code" != "200" ]]; then
    echo "FAIL: STRM HEAD returned $head_code ($strm_url)" >&2
    exit 1
fi
echo "  STRM HEAD OK ($head_code)"

if command -v ffmpeg >/dev/null 2>&1; then
    ffmpeg -v error -t "$DECODE_SECS" -i "$sample_file" -f null -
    echo "  ffmpeg decode OK"
elif command -v mpv >/dev/null 2>&1; then
    mpv --no-config --keep-open=no --idle=no --vo=null --ao=null "--length=$DECODE_SECS" --msg-level=all=error "$sample_file"
    echo "  mpv decode OK"
else
    echo "FAIL: Neither ffmpeg nor mpv found on PATH" >&2
    exit 1
fi

echo "=== LIVE E2E PASSED ==="
