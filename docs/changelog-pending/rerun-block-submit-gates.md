### Changed

- **`POST /alignment-definition/{N}/rerun-block` applies the submit gates, as
  `/work-ticket/{idx}/run` does.** It used to check only the align action's audience
  and scopes. It now runs the stored ticket through the same gate as `/run`, so the
  ticket's context and `resource_override` must still pass the action's current
  definition. A gate refusal is a 422 whose `reason` is `submit_gate_refused` (#998).
