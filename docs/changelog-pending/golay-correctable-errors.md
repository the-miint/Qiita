### Changed

- **The Golay demux assigns every read whose barcode it can correct (#1102).** `golay-demux`
  and `golay-demux-fastq` now default `golay_error_threshold` to 3.5, up from 1.5. The
  threshold counts bit-errors, not bases: the decoder reads a 12-base barcode as 24 bits,
  so one substituted base is 1 or 2 bit-errors. 3.5 accepts a barcode up to 3 bit-errors
  from a prep_sample's barcode, every error the Golay code can correct, which is the limit
  q2-demux decodes to; 1.5 accepted up to 1. In substituted barcode bases:
  - **One:** every read is assigned to its prep_sample. 1.5 dropped a third of them.
  - **Two:** 8 in 9 reads are assigned to their prep_sample. 1.5 dropped them all.
  - **Three or more:** a read can now be assigned to another prep_sample on the pool's
    roster; at 1.5 that took four. How often depends on how many barcodes the roster
    holds: with all 4,096, 23% of reads with three substituted bases go to another
    prep_sample, and fewer do with a smaller roster.

  A ticket that sets its own `golay_error_threshold` is unchanged.
