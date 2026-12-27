async (self, button) => {
  const prompt = self.querySelector('[data-start-prompt]');
  const feedback = self.querySelector('[data-start-feedback]');
  try {
    await navigator.clipboard.writeText(prompt.textContent);
    button.setAttribute('data-copied', '');
    feedback.textContent = '';
    button.setAttribute('aria-label', 'copied');
    clearTimeout(self._copyPromptTimer);
    self._copyPromptTimer = setTimeout(() => {
      button.removeAttribute('data-copied');
      button.removeAttribute('aria-label');
    }, 1500);
  } catch (_) {
    clearTimeout(self._copyPromptTimer);
    button.removeAttribute('data-copied');
    button.removeAttribute('aria-label');
    const range = document.createRange();
    range.selectNodeContents(prompt);
    const selection = window.getSelection();
    selection.removeAllRanges();
    selection.addRange(range);
    prompt.setAttribute('data-whole', '');
    feedback.textContent = 'Copy the selected prompt and paste it into your harness.';
  }
}
