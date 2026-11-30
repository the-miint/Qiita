### Fixed

- **A failed first ENA import no longer leaves an empty study behind (#930).** An item that creates
  its study now registers it in the same transaction, so a registration error, a study whose
  runs map to no pool, or one whose runs all fail rolls the study back and the item fails with
  no `study_idx`. Re-importing creates the study afresh; a rolled-back creation leaves gaps in
  the study idx and `QS` handle numbers. Imports of one accession now take turns, the second
  waiting for the first to commit or roll back. The waiter gives up after 90 s and its item
  fails with a reason naming the accession and saying another import holds it. A migration
  deletes the studies that earlier failed imports left empty, with their `QS` handles, grants
  and study-local fields, keeping any study with a sample, work ticket, tag or child study, or
  an import still running; the view `qiita.empty_ena_imported_study` lists what it deletes.
- **Writes naming the same user as owner or PI no longer wait on each other (#930).** Creating a
  study or biosample took a lock on its owner and PI that a second such write had to wait for
  until the first committed. A first ENA import holds its study and biosamples uncommitted for
  the whole registration, so other imports by the same submitter, and native creates naming
  them, waited behind it and could fail after 10 s. Deleting a user still waits for them.
