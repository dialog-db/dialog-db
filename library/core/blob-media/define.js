() => class extends HTMLElement {
  static observedAttributes = ["entity", "content-type", "name", "with"];
  #objectUrl = null;
  #generation = 0;
  connectedCallback() { this.render(); }
  attributeChangedCallback() { if (this.isConnected) this.render(); }
  disconnectedCallback() { this.#generation++; delete this.dataset.rendered; this.revoke(); }
  revoke() {
    if (this.#objectUrl) {
      URL.revokeObjectURL(this.#objectUrl);
      this.#objectUrl = null;
    }
  }
  url() {
    // The view names no space: it is that of the display around it.
      const scope = this.getAttribute("with") ||
        this.closest('[with*="@"]')?.getAttribute("with") || "";
    const entity = this.getAttribute("entity") || "";
    const at = scope.indexOf("@");
    if (at < 1 || !entity || scope.includes("{")) return null;
    return "/api/repository/" + scope.slice(at + 1) +
      "/branch/" + scope.slice(0, at) + "/blob/" + entity;
  }
  async objectUrl() {
    const url = this.url();
    if (!url) return null;
    const resp = await window.fetch(url);
    if (!resp.ok) return null;
    return URL.createObjectURL(await resp.blob());
  }
  render() {
    const key = [
      this.getAttribute("with"),
      this.getAttribute("entity"),
      this.getAttribute("content-type"),
      this.getAttribute("name"),
    ].join("|");
    if (this.dataset.rendered === key) return;
    this.dataset.rendered = key;
    this.#generation++;
    const root = this.shadowRoot || this.attachShadow({ mode: "open" });
    const type = this.getAttribute("content-type") || "";
    const name = this.getAttribute("name") || this.getAttribute("entity") || "";
    this.revoke();
    if (type.startsWith("image/")) {
      root.innerHTML = "<style>img { max-width: 100%; }</style>" +
        "<img part=\"media\">";
      root.querySelector("img").alt = name;
      const generation = this.#generation;
      this.objectUrl().then((u) => {
        if (!u) {
          delete this.dataset.rendered;
          return;
        }
        if (generation !== this.#generation) {
          URL.revokeObjectURL(u);
          return;
        }
        this.#objectUrl = u;
        root.querySelector("img").src = u;
      }).catch(() => { delete this.dataset.rendered; });
      return;
    }
    root.innerHTML =
      "<style>" +
      "[part=card] { display: flex; align-items: center; gap: 0.75rem; " +
      "padding: 0.75rem 1rem; border: 1px solid #d0d0d0; border-radius: 8px; " +
      "max-width: 28rem; font-family: system-ui, sans-serif; }" +
      "[part=name] { flex: 1; overflow-wrap: anywhere; }" +
      "[part=badge] { font-size: 0.75rem; color: #666; border: 1px solid #ddd; " +
      "border-radius: 4px; padding: 0.1rem 0.4rem; white-space: nowrap; }" +
      "[part=action] { cursor: pointer; }" +
      "</style>" +
      "<div part=\"card\"><span part=\"name\"></span>" +
      "<span part=\"badge\"></span>" +
      "<button part=\"action\" type=\"button\">Download</button></div>";
    root.querySelector("[part=name]").textContent = name;
    root.querySelector("[part=badge]").textContent = type || "file";
    root.querySelector("[part=action]").addEventListener("click", async () => {
      let u;
      try {
        u = await this.objectUrl();
      } catch {
        return;
      }
      if (!u) return;
      const a = document.createElement("a");
      a.href = u;
      a.download = name;
      a.click();
      URL.revokeObjectURL(u);
    });
  }
}
