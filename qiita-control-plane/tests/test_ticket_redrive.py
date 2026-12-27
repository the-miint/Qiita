"""`ticket_redrive.redrive_keeps_completed_steps`. What `drop_dead_step_rows` does
with it on a real ticket is covered by the `/run` tests: a download ticket's
completed ingest is deleted (`routes/test_sequenced_sample.py`), another action's
completed rows are kept (`routes/test_work_ticket.py`)."""

import pytest
from qiita_common.actions import (
    ALIGN_ACTION_ID,
    BCL_CONVERT_ACTION_ID,
    DOWNLOAD_ENA_STUDY_ACTION_ID,
    FASTQ_TO_PARQUET_ACTION_ID,
    READ_MASK_ACTION_ID,
)

from qiita_control_plane.ticket_redrive import redrive_keeps_completed_steps


def test_a_download_redrive_drops_its_completed_steps():
    assert redrive_keeps_completed_steps(DOWNLOAD_ENA_STUDY_ACTION_ID) is False


@pytest.mark.parametrize(
    "action_id",
    [ALIGN_ACTION_ID, BCL_CONVERT_ACTION_ID, FASTQ_TO_PARQUET_ACTION_ID, READ_MASK_ACTION_ID],
)
def test_other_redrives_keep_their_completed_steps(action_id):
    assert redrive_keeps_completed_steps(action_id) is True
