### Changed

- **`POST /alignment-definition/{N}/rerun-block` applies the submit gates, as
  `/work-ticket/{idx}/run` does.** It used to check only the align action's audience
  and scopes. It now runs the stored ticket through the same gate as `/run`, so the
  ticket's context and `resource_override` must still pass the action's current
  definition. A gate refusal is a 422 whose `reason` is `submit_gate_refused`; a
  ticket of another action or alignment is still refused `wrong_action` or
  `wrong_alignment` first (#998).

### Fixed

- **A stored `resource_override` that no longer validates is a 422, not a 500**, from
  both `rerun-block` and `/work-ticket/{idx}/run`, with the validation errors under
  `refused` (#998).
