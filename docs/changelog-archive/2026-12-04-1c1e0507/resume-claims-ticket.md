### Fixed

- **A dispatch that loses the race for a ticket no longer runs it or fails it (#1000).**
  The startup resume moved a ticket to `processing` from any unfinished state, and
  treated one already `processing` as its own, so a `pending` ticket that `/run`
  dispatched while its resume waited for a dispatch slot ran twice at once. Two fresh dispatches of one
  ticket (a submission's own and a `/run`) could also leave the losing one marking
  the running ticket `failed`. Every dispatch now claims its ticket before it runs: a
  fresh dispatch claims a `pending` ticket, and a resume claims one only if it is
  unchanged since startup. The dispatch that loses the claim exits without writing to
  the ticket. It still tops up the ticket's fan-out cohort, so a child cancelled before
  its dispatch claimed it still releases its held siblings.
