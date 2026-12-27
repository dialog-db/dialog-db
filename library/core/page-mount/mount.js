(self) => {
  self.dispatchEvent(new CustomEvent('mount', { bubbles: true, detail: self.location() }));
}
