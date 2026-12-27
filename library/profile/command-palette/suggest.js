(self) => {
  // Show the chosen proposal's completion ahead of the cursor, selected,
  // so typing replaces it and Tab keeps it.
  const input = self.__input;
  const typed = self.__typed || '';
  const proposal = (self.__proposals || [])[self.__index];
  const completion = self.__complete && proposal && proposal.completion;
  if (completion) {
    input.value = completion;
    input.setSelectionRange(typed.length, completion.length, 'forward');
  } else if (input.value !== typed) {
    input.value = typed;
  }
}
