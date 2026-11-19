-- The measurements behind a `data_type` QC row: one row per check, replaced with it.

-- migrate:up
CREATE TABLE qiita.prep_sample_data_type_metric (
    qc_check_idx             BIGINT PRIMARY KEY
                                 REFERENCES qiita.prep_sample_qc_check(idx) ON DELETE CASCADE,
    n_sampled                INTEGER NOT NULL,
    marker_16s_fraction      DOUBLE PRECISION NOT NULL,
    marker_18s_fraction      DOUBLE PRECISION NOT NULL,
    marker_23s_28s_fraction  DOUBLE PRECISION NOT NULL,
    marker_5s_5_8s_fraction  DOUBLE PRECISION NOT NULL,
    unclassified_fraction    DOUBLE PRECISION NOT NULL,
    dominant_class           TEXT,
    marker_16s_reference_idx     BIGINT NOT NULL
                                     REFERENCES qiita.reference(reference_idx) ON DELETE RESTRICT,
    marker_18s_reference_idx     BIGINT NOT NULL
                                     REFERENCES qiita.reference(reference_idx) ON DELETE RESTRICT,
    marker_23s_28s_reference_idx BIGINT NOT NULL
                                     REFERENCES qiita.reference(reference_idx) ON DELETE RESTRICT,
    marker_5s_5_8s_reference_idx BIGINT NOT NULL
                                     REFERENCES qiita.reference(reference_idx) ON DELETE RESTRICT,

    CONSTRAINT prep_sample_data_type_metric_n_sampled_positive CHECK (n_sampled > 0),
    CONSTRAINT prep_sample_data_type_metric_fractions_in_range CHECK (
        marker_16s_fraction BETWEEN 0 AND 1
        AND marker_18s_fraction BETWEEN 0 AND 1
        AND marker_23s_28s_fraction BETWEEN 0 AND 1
        AND marker_5s_5_8s_fraction BETWEEN 0 AND 1
        AND unclassified_fraction BETWEEN 0 AND 1
    ),
    CONSTRAINT prep_sample_data_type_metric_fractions_sum_to_one CHECK (
        abs(marker_16s_fraction + marker_18s_fraction + marker_23s_28s_fraction
            + marker_5s_5_8s_fraction + unclassified_fraction - 1) <= 1e-6
    ),
    CONSTRAINT prep_sample_data_type_metric_dominant_class_values CHECK (
        dominant_class IN ('marker_16s', 'marker_18s', 'marker_23s_28s', 'marker_5s_5_8s')
    )
);

COMMENT ON TABLE qiita.prep_sample_data_type_metric IS
    'Share of sampled reads per rRNA marker class, and the references classified against, '
    'for a data_type QC check. Python twins: qiita_common.qc_metrics.DataTypeMetrics, '
    'MarkerClass (dominant_class).';

-- migrate:down

DROP TABLE qiita.prep_sample_data_type_metric;
