(self, message) => {
  const note = self.querySelector('[role=status]');
  if (note) note.textContent = message;
}
