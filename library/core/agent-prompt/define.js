() => class extends HTMLElement {
  static observedAttributes = ["link"];
  connectedCallback() {
    this.observer = new MutationObserver(() => this.render());
    this.observer.observe(this, { childList: true, subtree: true });
    this.render();
  }
  disconnectedCallback() { this.observer?.disconnect(); }
  attributeChangedCallback() { if (this.isConnected) this.render(); }
  render() {
    let mode = "";
    try {
      const hash = new URL(this.getAttribute("link")).hash;
      mode = /^#tonk-agent-v[12]=/.test(hash) ? "scoped" : "unsupported";
    } catch (_) {}
    for (const block of this.querySelectorAll("[data-agent-mode]")) {
      block.hidden = block.dataset.agentMode !== mode;
    }
    let page;
    try { page = new URL(this.getAttribute("link")); } catch (_) {}
    const local = page && ["localhost", "127.0.0.1", "[::1]"].includes(page.hostname);
    const copy = this.querySelector(".agent-prompt__copy");
    const prompt = copy?.getAttribute("value") || "";
    if (page && page.origin !== "https://tonk.network" && prompt.includes("npx --yes @tonk/cli")) {
      const executable = local ? "tonk" : "npx --yes @tonk/cli";
      const selectedPrompt = prompt
        .replaceAll("npx --yes @tonk/cli", executable)
        .replace(
          `${executable} join '`,
          `${executable} join --via ${JSON.stringify(page.origin)} '`,
        );
      copy.setAttribute("value", selectedPrompt);
    }
  }
}
