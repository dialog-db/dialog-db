(self, value) => {
  if (self !== self.ownerDocument?.activeElement) self.textContent = value ?? '';
}
