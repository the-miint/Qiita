### Fixed

- **A stored ASV keeps its sequence when a later run loads it again (#1071).** An ASV and its
  reverse complement are one feature, and a later load used to replace the stored
  sequence with whichever strand that run saw, changing the md5 a feature table reports
  for it. The data plane now copies in only the ASVs the lake does not hold. A stored ASV
  with no sequence, left by an amplicon run from before sequences were stored inline, is
  still replaced.
