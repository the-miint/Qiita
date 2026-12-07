### Added

- **A combined feature table's tree carries the de novo genomes where they were placed (#1007).** `qiita feature-table build --denovo-alignment-idx … --tree` no longer refuses because the de novo genomes have no tip. Each published MAG and LCG with a krepp placement on the table's reference's active build is inserted into the reference's tree, named by its published `QF` handle, before the tree is sheared to the published rows: a MAG from its candidate on its JEST consensus edge, an LCG from all its candidates, across every current placement run at any cap fraction, with miint's `tree_resolve_placement` keeping one per genome ([its rule](https://the-miint.github.io/duckdb-miint/phylogeny/#resolve-placements)). A published de novo genome with no placement is left out of the tree. The manifest records, under `table.denovo.tree`, the `params_hash` of each placement used and the number of published de novo genomes left out. In the published tree, a placed tip and the node its placement split an edge at have a NULL `edge_id`.
- **`POST /api/v1/assembly/{processing_idx}/placement/parquet` (#1007)** serves those placements for one assembly processing's cohort on a reference, as Parquet, under `assembly:doget`. It answers 409 when a run of the cohort was placed over an earlier membership of its assembly run, and the build refuses a placement of a genome its genome map did not hold.

### Changed

- **The data plane's `current_placement_runs` action also returns the asked runs that are not current, as `stale_runs` (#1007).** Its `runs` answer is unchanged.
