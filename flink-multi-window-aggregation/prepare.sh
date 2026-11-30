#!/bin/bash
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p .runtime evidence
connector=.runtime/connector.jar
if [ ! -s "$connector" ]; then
  curl -fL --retry 2 --connect-timeout 20 --max-time 900 \
    https://repo.maven.apache.org/maven2/org/apache/fluss/fluss-flink-1.20/1.0.0/fluss-flink-1.20-1.0.0.jar \
    -o "$connector.tmp"
  mv "$connector.tmp" "$connector"
fi
python3 - <<'PY2'
import hashlib,json
from pathlib import Path
expected=json.loads(Path('runtime/artifacts.json').read_text())['connector']['sha256']
with open('.runtime/connector.jar','rb') as connector:
    actual=hashlib.file_digest(connector,'sha256').hexdigest()
if actual != expected:
    raise SystemExit('Connector checksum mismatch')
PY2
docker compose build
docker compose up -d

python3 - <<'PYWAIT'
import time,urllib.request
for i in range(90):
 try:
  urllib.request.urlopen('http://127.0.0.1:18096/overview',timeout=2).close()
  break
 except OSError:time.sleep(1)
else:raise SystemExit('Flink REST endpoint did not become ready')
PYWAIT
