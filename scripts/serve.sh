#!/usr/bin/env bash
# serve.sh TREE PORT RUN: tonk of a worktree on a port of its own (dev-web.sh with a port).
set -euo pipefail
ROOT=$1 PORT=$2 RUN=$3; mkdir -p "$RUN"; export PATH="$HOME/.local/bin:$PATH"; cd "$ROOT"
export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_BUILD_JOBS=4
cargo run -q --bin tonk-access-local --features helpers >"$RUN/access.log" 2>"$RUN/access.err" & echo $! >"$RUN/access.pid"
until ORIGIN="$(sed -n 's|^ACCESS_SERVICE_URL=||p' "$RUN/access.log" | head -n1)" && [ -n "$ORIGIN" ]; do kill -0 "$(cat "$RUN/access.pid")" || { tail -30 "$RUN/access.err"; exit 1; }; sleep 2; done
cp rust/tonk-ui/Trunk.toml rust/tonk-ui/.Trunk.dev.toml
for path in "/@" "/.well-known/tonk" "/.well-known/did.json" "/customer/"; do printf '\n[[proxies]]\nbackend = "%s%s"\n' "$ORIGIN" "$path" >>rust/tonk-ui/.Trunk.dev.toml; done
# A watched crate that is gone stops trunk.
python3 -I - <<'P'
import re,os
p='rust/tonk-ui/.Trunk.dev.toml'; s=open(p).read()
for m in set(re.findall(r'"(\.\./[^"]+)"',s)):
    if not os.path.exists('rust/tonk-ui/'+m): s=re.sub(r'\s*"'+re.escape(m)+r'",?','',s); print('not watched:',m)
open(p,'w').write(s)
P
cp rust/tonk-ui/index.html rust/tonk-ui/.index.dev.html
exec trunk serve "$PWD/rust/tonk-ui/.index.dev.html" --port "$PORT" --html-output index.html --config rust/tonk-ui/.Trunk.dev.toml --proxy-backend "$ORIGIN/ucan/" >"$RUN/trunk.log" 2>&1
