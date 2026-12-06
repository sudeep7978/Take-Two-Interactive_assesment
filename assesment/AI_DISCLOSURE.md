# AI Usage Disclosure

## Tools Used

- Microsoft Copilot
- Claude

## How AI Was Used

I used AI mainly to improve code readability, documentation, and some implementation approaches. I developed and implemented the core PySpark pipeline logic, transformations, joins, data quality conditions, and analytical SQL queries myself.

AI assistance was used in these areas:

- **Documentation:** AI helped me structure and draft `README.md` and `DATA_DICTIONARY.md`. I checked the descriptions against my implementation and adjusted them where needed.
- **Code readability:** AI helped with function-level comments, docstrings, and organizing the code into a more readable structure.
- **Logging:** AI helped draft logging statements and improve how validation failures and record counts are reported.
- **Technical guidance:** AI suggested ways to improve data quality handling. For example, it suggested collecting validation errors in a list and reporting them together, instead of raising a separate exception for each failed condition.Initially what i was doing is rasing the error after each vaiolations instead now iam appending all the error in a error []
- and rasing it at the end

## Contribution Estimate

| Source | Share of assignment |
|---|---|
| Completed independently | ~80% |
| AI-assisted | ~20% |

I wrote the core processing logic and analytical SQL. AI contributed mainly supporting parts of the code, such as logging and comments.

## Review and Corrections

- I reviewed AI suggestions before adding them to the implementation.
- Some suggestions were more complex than this time-boxed assignment needed, so I simplified them to keep the pipeline readable and focused on the requirements.
- I understand the submitted implementation and can explain the design decisions and extend the code during the panel.

