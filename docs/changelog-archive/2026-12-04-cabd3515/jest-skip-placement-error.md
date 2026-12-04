### Changed

- **`jest_filter` no longer asks JEST for the consensus placement error (#992).** Nothing
  read it, and JEST 0.3.2 computes it inside an `omp critical` block that copies the whole
  tree for each placement node, so the step's threads ran one at a time. On a
  100,000-tip synthetic tree with 4 threads the step took 46.1 s instead of 234.7 s, with
  the same consensus and filter output. The JEST image rebuilds at the deploy under the
  same name.
