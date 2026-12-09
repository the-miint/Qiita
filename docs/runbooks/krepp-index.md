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
  jest/    labelled.nwk (the backbone tree with JEST's clade labels), and JEST's two
           filter nulls for that tree: pre_null.json and post_null.json
```

The SLURM job user must be able to write into the top-level folder (registration writes
two files there) and read everything.

Make the two nulls with the JEST image the placements run
(`assembly-placement-jest-<version>.sif`, `workflows/assembly-placement/sif-build.d/jest.env`),
from `jest/labelled.nwk`, at 10^7 trials and JEST's default sampling (10 random
placements per trial, seed 48): JEST refuses, at each placement, a null made with
other sampling settings or from another tree.

```
B=PATH_DERIVED/references/18/krepp/w43_r0-25
SIF=PATH_DERIVED/images/assembly-placement-jest-0.4.13.sif
cd /tmp
apptainer exec --no-home "$SIF" JEST random-placement-uncertainty \
  -t "$B/jest/labelled.nwk" -o "$B/jest/pre_null.json" --trials 10000000 -rp 10 -n 16
apptainer exec --no-home "$SIF" JEST random-placement-dispersion \
  -t "$B/jest/labelled.nwk" -o "$B/jest/post_null.json" --trials 10000000 -rp 10 -n 16
```

Measured with JEST 0.4.12 on reference 18's tree, each took about 6 minutes on 16 CPUs,
peaked at 17.9 GB, and wrote about 240 MB. Registration checks that the two are JEST's pre and
post nulls with one trial count, and records it; JEST checks, at each placement, that
they were made from the tree it is handed. A build folder is sealed at registration,
so a build that needs new nulls (a new JEST that changes them) is a new build label.

## 2. Register

```
qiita ticket submit --action-id reference-index-register --action-version 1.0.0 \
  --scope-target-json '{"kind": "reference", "reference_idx": 18}' \
  --context-json '{"build_label": "w43_r0-25"}'
```

The job checks the folder and the trees, then hashes every file and
writes `manifest.json` and `SHA256SUMS`. The new row is `registered`, and is not served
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
(`placement_reference_idx` is a required context key, with no default; `cap_fraction`
is optional, default 0.33). To place runs that completed without placement, on another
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
