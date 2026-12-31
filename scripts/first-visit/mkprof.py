"""mkprof.py WORKER_JS: have the glue of an instrumented worker answer `/__prof` with its notes."""
import re, sys

path = sys.argv[1]
s = open(path).read()
assert s.count("wasm = instance.exports;") == 1
s = s.replace("wasm = instance.exports;", "wasm = instance.exports; self.__w = wasm;")
hook = """
self.addEventListener('fetch', (e) => { if (!e.request.url.endsWith('/__prof')) return; e.stopImmediatePropagation();
 const m = self.__w.memory; const at = self.__at ??= m.grow(16) * 65536; const n = self.__w.__write_profile(at, 16 * 65536);
 e.respondWith(new Response(new Uint8Array(m.buffer, at, n).slice())); });
"""
last = [m.end() for m in re.finditer(r"^import [^\n]*;\n", s, re.M)]
at = last[-1] if last else 0
open(path, "w").write(s[:at] + hook + s[at:])
