(self, text) => {
  const line = self.querySelector('[data-ceremony-status]');
  if (!line) return;
  if (line.textContent !== text) line.textContent = text;
  if (line.hidden !== !text) line.hidden = !text;
  self.seat();
}
