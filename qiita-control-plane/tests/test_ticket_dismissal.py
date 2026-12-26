"""`dismissed_sql`: the alias it interpolates must be a bare SQL identifier."""

import pytest

from qiita_control_plane.ticket_dismissal import dismissed_sql


def test_dismissed_sql_names_the_alias():
    sql = dismissed_sql("wt")
    assert "wt.work_ticket_idx" in sql
    assert "wt.state" in sql


@pytest.mark.parametrize("alias", ["wt.x", "wt; DROP TABLE qiita.work_ticket", "", "1wt"])
def test_dismissed_sql_refuses_a_non_identifier_alias(alias):
    with pytest.raises(ValueError, match="bare SQL identifier"):
        dismissed_sql(alias)
