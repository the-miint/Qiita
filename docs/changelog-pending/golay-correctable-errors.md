### Changed

- **The Golay demux assigns every read whose barcode it can correct (#1102).** `golay-demux`
  and `golay-demux-fastq` now default `golay_error_threshold` to 3.5, up from 1.5: a read
  whose index read carries a barcode up to 3 bit-errors from a prep_sample's barcode is
  assigned to that prep_sample, where before only up to 1 was. Every error of up to 3 bits
  in a 12-base Golay barcode is correctable, and QIIME 2's q2-demux corrects to the same
  radius (`q2_demux/_ecc.py`). The cost of the wider radius: a read whose index-read
  barcode is 5 or more bit-errors from its prep_sample's barcode can be within 3 of
  another prep_sample's barcode, and is then assigned to that prep_sample; at the old
  default that took 7 or more errors. A ticket that sets its own `golay_error_threshold`
  is unchanged.
