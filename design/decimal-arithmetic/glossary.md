# Terms for arithmetic

- **Value** is the number a fact identifies. One, 1.0 and 1.00 name it equally.
- **View** is a type's interpretation of a stored value, including its range and precision. A value outside the range is invisible through that view.
- **Scale** counts places after the decimal point here. At scale two the spacing is 0.01 everywhere.
- **Significant digits** count from the first nonzero digit. At three significant digits, 1234 and 0.01234 round to 1230 and 0.0123 respectively under nearest rounding.
- **Rounding mode** chooses which representable neighbor to use. Floor chooses the lower one. Half-even picks the nearest, breaking ties toward an even last retained digit.
- **Result view** is the type fixed by the rule producing a value. A reader's view applies later.
- **Exact** means equal to the mathematical result for the given inputs. It says nothing about measurement accuracy or the history of those inputs.
