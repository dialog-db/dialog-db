(self) => {
  self.addEventListener('keydown', (event) => {
    switch (event.key) {
      case 'ArrowDown': event.preventDefault(); self.move(1); break;
      case 'ArrowUp': event.preventDefault(); self.move(-1); break;
      case 'Home': event.preventDefault(); self.items()[0]?.focus({ preventScroll: true }); break;
      case 'End': {
        event.preventDefault();
        const items = self.items();
        items[items.length - 1]?.focus({ preventScroll: true });
        break;
      }
      case 'Escape': {
        // A modal nested under a menu owns Escape while it is open.
        // Preventing the key here would cancel the native dialog's
        // close action and strand focus inside an invisible menu.
        if (event.target?.closest?.('tonk-dialog')?.open) break;
        event.preventDefault(); self.close(true); break;
      }
    }
  });
}
