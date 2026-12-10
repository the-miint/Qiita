### Changed

- **`GET /api/v1/biosample/{biosample_idx}/study/list` is open to any caller who may read the biosample (#1042).** It no longer requires `wet_lab_admin`. A caller below that role needs a read path to the biosample, as `GET /api/v1/biosample/{biosample_idx}` does, and sees only the linked studies whose data they may read; a study the caller reads only through its public default is listed with `study_idx` null. A retired biosample answers 404 to every caller, as the biosample's own GET does; a `wet_lab_admin` used to get its list.
- **A biosample's or prep_sample's study list carries each study's `export_entity_id` and `title` (#1042).** Both lists add the two fields to every row, so a client no longer reads each study to show it.
