### Changed

- **The Golay demux accepts every correctable barcode error (#N).** `golay-demux` and
  `golay-demux-fastq` default `golay_error_threshold` to 3.5, up from 1.5, so a barcode
  read up to 3 bit-errors from its codeword is assigned to its prep_sample instead of
  only up to 1. This matches q2-demux: a 12-base Golay code corrects every error of up
  to 3 bits and detects every 4-bit one (Hamady & Knight 2009). A ticket that passes its
  own `golay_error_threshold` is unchanged. Both workflows stay at 1.0.0.
