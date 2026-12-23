// Serves this directory, and the pictures, each late by 200 to 1500 ms.
import http from "node:http";
import fs from "node:fs";
import path from "node:path";
const here = path.dirname(new URL(import.meta.url).pathname);
const TYPES = { ".js": "text/javascript", ".wasm": "application/wasm" };
export function serve(port = 0) {
  const server = http.createServer((request, response) => {
    const url = new URL(request.url, "http://x");
    const picture = url.pathname.match(/^\/picture\/(\d+)$/);
    if (picture) {
      const n = Number(picture[1]);
      const tall = 100 + ((n * 37) % 300);
      setTimeout(() => {
        response.writeHead(200, { "content-type": "image/svg+xml", "cache-control": "no-store" });
        response.end(`<svg xmlns="http://www.w3.org/2000/svg" width="300" height="${tall}"><rect width="300" height="${tall}" fill="#9bc"/></svg>`);
      }, 200 + ((n * 131) % 1300));
      return;
    }
    const name = path.basename(url.pathname);
    // The chat's wasm, as `wasm-bindgen --target web` writes it, and the
    // page's applier.
    const file =
      url.pathname === "/" ? path.join(here, "page.html")
      : url.pathname.startsWith("/pkg/") ? path.join(here, "../../../../target/steady-chat", name)
      : url.pathname === "/applier.js" ? path.join(here, "../../src/applier.js")
      : path.join(here, name);
    if (!fs.existsSync(file)) return response.writeHead(404).end();
    response.writeHead(200, { "content-type": TYPES[path.extname(file)] || "text/html" });
    response.end(fs.readFileSync(file));
  });
  return new Promise((done) => server.listen(port, "127.0.0.1", () => done(server)));
}
if (process.argv[1] === new URL(import.meta.url).pathname) {
  const server = await serve(Number(process.argv[2] || 8799));
  console.log(`http://127.0.0.1:${server.address().port}/`);
}
