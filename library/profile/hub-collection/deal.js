(self) => {
  const cards = [...self.querySelectorAll('.space-card[data-space-subject]')];
  const frames = cards.map(card => self.frame(card.dataset.spaceSubject ?? ''));
  const stepDown = { 15: 7, 7: 3, 3: 1, 1: 1 };
  frames.forEach((frame, index) => {
    if (!index) return;
    const previous = frames[index - 1];
    const weight = Math.max(frame.right, frame.bottom);
    const previousWeight = Math.max(previous.right, previous.bottom);
    if (weight === 1 && previousWeight === 1) {
      frame.right = 3;
    } else if (weight >= 7 && weight === previousWeight) {
      if (frame.right === weight) frame.right = stepDown[frame.right];
      if (frame.bottom === weight) frame.bottom = stepDown[frame.bottom];
      frame.left = Math.min(frame.left, frame.bottom);
    }
  });
  const desktop = { 1: 0, 3: 2, 7: 6, 15: 14 };
  const mobile = { 1: 0, 3: 2, 7: 4, 15: 7 };
  cards.forEach((card, index) => {
    const frame = frames[index];
    card.style.setProperty('--fr-r', `${desktop[frame.right]}px`);
    card.style.setProperty('--fr-b', `${desktop[frame.bottom]}px`);
    card.style.setProperty('--fr-l', `${desktop[frame.left]}px`);
    card.style.setProperty('--fr-r-mobile', `${mobile[frame.right]}px`);
    card.style.setProperty('--fr-b-mobile', `${mobile[frame.bottom]}px`);
    card.style.setProperty('--fr-l-mobile', `${mobile[frame.left]}px`);
    card.style.setProperty('--fr-fb', frame.bottomReach.toFixed(3));
    card.style.setProperty('--fr-fl', frame.leftReach.toFixed(3));
  });
}
