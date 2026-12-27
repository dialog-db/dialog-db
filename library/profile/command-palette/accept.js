(self) => {
  const input = self.__input;
  const end = input.value.length;
  input.setSelectionRange(end, end);
  self.__typed = input.value;
  // Taken: the next completion waits for the next keystroke.
  self.__complete = false;
  self.update();
}
