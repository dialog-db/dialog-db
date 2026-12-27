(self) => {
  const id = self.getAttribute('id');
  return id ? document.querySelector(`[aria-controls="${id}"]`) : null;
}
