### Changed

- **A reference load that would give an already-linked sequence a second genome name is
  refused (#984).** Sequences are shared by every reference that holds them, so a genome
  map that names a sequence only under genome names it is not yet linked to (such as
  `GCA_G000006865` for a sequence linked to `G000006865`) would add a second genome to
  it in every one of those references' genome maps, and a feature table would split
  each read on it between the two. `mint-features` now refuses such a map before
  writing any of its links, naming the first of them by FASTA header with both sets
  of names (up to 20, as many as fit in the ticket's failure reason). Two loads at once
  take turns: the second waits for the first's links and is checked against them. A map that keeps one of a sequence's existing genome names may add
  others (a sequence shared by two organisms), and loading the same map again still
  succeeds. `qiita reference load --allow-genome-conflicts` writes the links anyway;
  it is refused without `--genome-map`.
