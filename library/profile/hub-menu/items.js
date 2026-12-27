(self) => [...self.querySelectorAll('[role=menuitem]')].filter(
  (item) => !item.hidden
    && item.getAttribute('aria-disabled') !== 'true'
    && !item.matches(':disabled'))
