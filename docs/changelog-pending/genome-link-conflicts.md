### Changed

- **A reference load that would give an already-linked sequence a second genome name is
  refused (#N).** Sequences are shared by every reference that holds them, so a genome
  map that names a sequence only under genome names it is not yet linked to (such as
  `GCA_G000006865` for a sequence linked to `G000006865`) would add a second genome to
  it in every one of those references' genome maps, and a feature table would split
  each read on it between the two. `mint-features` now refuses such a map before
  writing any of its links, naming the first 20 sequences by FASTA header with both
  sets of names. A map that keeps one of a sequence's existing genome names may add
  others (a sequence shared by two organisms), and loading the same map again still
  succeeds. `qiita reference load --allow-genome-conflicts` writes the links anyway;
  it is refused without `--genome-map`.
