### Fixed

- **`POST /feature-table` refuses a feature whose stored sequence is NULL or empty
  (#1039).** It answered such a feature with `sequence: null` and `md5: null` and minted
  it a permanent QF handle. It now answers 500 naming the fault, before any handle is
  minted. An ASV registered only before the deploy that stored the sequence inline has
  such a row; re-running an amplicon load over those prep_samples rewrites it.
