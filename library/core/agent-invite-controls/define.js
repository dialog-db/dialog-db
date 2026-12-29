() => class extends HTMLElement {
  static observedAttributes = ["mode"];
  connectedCallback() {
    this.observer = new MutationObserver(() => this.render());
    this.observer.observe(this, { childList: true, subtree: true });
    this.afterRegistration = () => {
      if (["account", "activation"].includes(this.getAttribute("mode"))) {
        this.dispatchEvent(new CustomEvent("mount", { bubbles: true }));
      }
    };
    window.addEventListener("tonk:registration-closed", this.afterRegistration);
    this.onclick = event => {
      const button = event.target.closest("[data-invite-account]");
      if (!button || button.hidden) return;
      globalThis.tonk.register(JSON.stringify({
        reason: this.getAttribute("mode") === "activation"
          ? "agent-invite-activation" : "agent-invite-account"
      }));
    };
    this.render();
  }
  disconnectedCallback() {
    this.observer?.disconnect();
    window.removeEventListener("tonk:registration-closed", this.afterRegistration);
    this.onclick = null;
  }
  attributeChangedCallback() { if (this.isConnected) this.render(); }
  render() {
    const mode = this.getAttribute("mode");
    for (const button of this.querySelectorAll("[data-invite-action]")) {
      button.hidden = !button.dataset.inviteAction.split(" ").includes(mode);
    }
    const account = this.querySelector("[data-invite-account]");
    if (account) {
      const label = mode === "activation" ? "verify account" : "create an account or sign in";
      if (account.textContent !== label) account.textContent = label;
    }
  }
}
