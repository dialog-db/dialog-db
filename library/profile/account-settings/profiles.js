(self) => {
  for (const button of self.querySelectorAll('[data-settings-profile]')) {
    const active = button.dataset.active === 'true';
    if (button.disabled !== active) button.disabled = active;
    const state = button.querySelector('[data-switch-state]');
    const label = active ? 'current' : 'switch';
    if (state && state.textContent !== label) state.textContent = label;
  }
}
