(self) => {
  if (self.__wired) return;
  self.__wired = true;
  self.addEventListener('click', event => {
    if (event.target?.closest?.('[data-resend-activation]')) self.request();
  });
}
