(self) => {
  const seat = self.querySelector('[data-custody-seat]');
  if (!seat) return;
  const box = seat.getBoundingClientRect();
  if (!(box.width > 0 && box.height > 0)) return;
  window.tonk?.register?.(JSON.stringify({
    reason: 'custody-anchor',
    anchor: { left: box.left, bottom: box.top - 7, width: box.width },
  }));
}
