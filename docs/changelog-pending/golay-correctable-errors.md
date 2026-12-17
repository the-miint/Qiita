### Changed

- **The Golay demux assigns every read whose barcode it can correct (#N).** `golay-demux`
  and `golay-demux-fastq` now default `golay_error_threshold` to 3.5, up from 1.5: an
  index read whose barcode is up to 3 bit-errors from a prep_sample's barcode is assigned
  to that prep_sample, where before only up to 1 was. Every error of up to 3 bits in a
  12-base Golay barcode is correctable, and q2-demux decodes to the same radius. The
  trade-off is q2-demux's too: a barcode 5 or more bit-errors from its own can now fall
  within 3 of another prep_sample's and be assigned to it, where before that took 7. A
  ticket that sets its own `golay_error_threshold` is unchanged.
