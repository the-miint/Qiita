# krepp placement index: register, activate, remove

For the operator who brings a krepp index built outside Qiita into service on a
reference. What the states mean and what each check covers: [reference-data](../architecture/reference-data.md#krepp-placement-index-builds).

Throughout, reference `18` and build label `w43_r0-25` are the example. A build label is
one path segment (letters, digits, `.`, `_`, `-`); a rebuild gets a new label, never the
same folder overwritten.

## Before you start

- The reference is `active` and its phylogeny is in the lake, fully numbered. A tree
  loaded before the loader numbered trees needs
  `POST /api/v1/reference/18/phylogeny/mint-edge-id` first (registration refuses an
  unnumbered tree and says so).
- Optional: `PATH_NODE_LOCAL` in `compute-orchestrator.env` (e.g. `/scratch/qiita-miint`,
  created by the cluster admins on every node, writable by the job user): the node
  cache ([storage](../architecture/storage.md)). The deploy's readiness check fails
  when it is set but not a writable directory on the node the probe ran on. The
  placement steps read the active build through it.

## 1. Place the build at its master path

```
PATH_DERIVED/references/18/krepp/w43_r0-25/
  index/   the krepp index directory as krepp_index_create wrote it, all partitions
           of one index, nothing else (registration hashes whatever is there)
  jest/    labelled.nwk (the backbone tree with JEST's clade labels), nothing else
```

The SLURM job user must own every file and be able to write into the top-level folder
and into `jest/`: registration writes JEST's two filter nulls into `jest/` and two
files into the top-level folder, and makes every file read-only (`0440`), which only a
file's owner can do. It refuses a build with a file it does not own before it makes
the nulls.

A new build of an existing build's index, for nulls another JEST makes, is not placed
by hand: name the existing build in `from_build_label` (§2), and registration makes
the folder, hard-linking the index (the two folders share its files on disk; a sealed
folder refuses symlinks) and copying `labelled.nwk`. The job user then also needs
write access to `references/18/krepp/` and the right to hard-link the existing build's
index files.

## 2. Register

```
qiita ticket submit --action-id reference-index-register --action-version 1.0.0 \
  --scope-target-json '{"kind": "reference", "reference_idx": 18}' \
  --context-json '{"build_label": "w43_r0-25"}'
# or, a new build of w43_r0-25's index:
#   --context-json '{"build_label": "w43_r0-25-j0413", "from_build_label": "w43_r0-25"}'
```

The ticket checks the folder and the trees, makes JEST's two filter nulls for the tree
in the JEST image (`workflows/assembly-placement/jest_nulls.sh` says how, and what it
took for reference 18's tree), puts them in `jest/`, then
hashes every file and writes `manifest.json` and `SHA256SUMS`, recording the JEST
version that made the nulls, and makes every file read-only (`0440`). A null already in `jest/` that is not the one it made is
refused, not overwritten. With `from_build_label` it first makes the folder; a folder
already holding files that are not the existing build's is refused. A placement
refuses a build whose nulls another JEST version made: after a JEST bump, register a
new build with `from_build_label` set to the active build's label, and activate it. The new row is `registered`, and is not served
until it is activated. Its row, from `GET /api/v1/reference/18/index` (`reference:read`),
has the `reference_index_idx` and, in `params.sha256sums_sha256`, the hash every copy is
checked against. Do not change the folder after this: a job that reads it refuses a
changed file list or size, and a job that copies it to a node hashes every file.

## 3. Activate

```
qiita ticket submit --action-id reference-index-activate --action-version 1.0.0 \
  --scope-target-json '{"kind": "reference", "reference_idx": 18}' \
  --context-json '{"reference_index_idx": <idx>}'
```

The build becomes `active`; the reference's previous active build, if any, becomes
`retired`; a ticket fixed to a retired build may still read it. Nothing is copied
to the nodes.

## 4. Place the assembly runs

Once a build is active, long-read-assembly 1.0.3 places every run it assembles on it
(`placement_reference_idx` is a required context key, with no default, which
`qiita ticket submit --context-json` takes as `"placement_reference": {"name": …,
"version": …}`; `cap_fraction` is optional, default 0.33). To place runs that completed without placement, on another
build, with another krepp, at another cap fraction or with other JEST or N-join
settings (`runner.placement_settings_params`), or whose membership changed
since:

```
qiita-admin backfill assembly-placement                # dry run: what would be placed
qiita-admin backfill assembly-placement --execute      # one ticket per prep_sample
```

It places on reference 18 at cap fraction 0.33 unless `--reference-idx` or
`--cap-fraction` names another, and needs
`DATABASE_URL` and a system_admin PAT. Re-run it until nothing is
writable. A run listed as residue for membership rows without a genome needs
`qiita-admin backfill assembly-genome` first. A run listed under deprecated placement
settings is not submitted: the placement processing those settings mint for it is
deprecated, and the mint refuses it. What a placement writes and when it counts
as current: [reference-data](../architecture/reference-data.md#placements-of-assembly-subjects).

## 5. Remove a build no longer needed

```
qiita-admin krepp-index remove --reference-idx 18 --reference-index-idx <idx>
```

Only a `registered` or `retired` build, and only when no ticket fixed to it is running
or still has a cancel's reap pending. Then delete its master folder if it will not be
reused. Node copies of a removed build are not deleted (#942). A finished ticket
fixed to a removed build cannot be restarted with `/run`; submit it again. A reference
cannot be deleted while it has a krepp build that is not removed.
