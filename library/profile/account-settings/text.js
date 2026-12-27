(self, selector, value) => {
  const target = self.querySelector(selector);
  if (target && target.textContent !== value) target.textContent = value;
}
