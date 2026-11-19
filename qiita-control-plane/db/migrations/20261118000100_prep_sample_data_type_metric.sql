-- The measurements behind a `data_type` QC row: one row per check, replaced with it.

-- migrate:up

-- Target of the composite FK below, which pins a metric row to a `data_type` check.
ALTER TABLE qiita.prep_sample_qc_check
    ADD CONSTRAINT prep_sample_qc_check_idx_check_key UNIQUE (idx, "check");

CREATE TABLE qiita.prep_sample_data_type_metric (
    qc_check_idx             BIGINT PRIMARY KEY,
    "check"                  TEXT NOT NULL DEFAULT 'data_type',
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

    CONSTRAINT prep_sample_data_type_metric_check_is_data_type CHECK ("check" = 'data_type'),
    FOREIGN KEY (qc_check_idx, "check")
        REFERENCES qiita.prep_sample_qc_check (idx, "check") ON DELETE CASCADE,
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
    ),
    CONSTRAINT prep_sample_data_type_metric_dominant_class_is_largest CHECK (
        (dominant_class IS NULL AND greatest(marker_16s_fraction, marker_18s_fraction,
            marker_23s_28s_fraction, marker_5s_5_8s_fraction) = 0)
        OR (dominant_class IS NOT NULL
            AND greatest(marker_16s_fraction, marker_18s_fraction,
                marker_23s_28s_fraction, marker_5s_5_8s_fraction) > 0
            AND CASE dominant_class
                WHEN 'marker_16s' THEN marker_16s_fraction
                WHEN 'marker_18s' THEN marker_18s_fraction
                WHEN 'marker_23s_28s' THEN marker_23s_28s_fraction
                WHEN 'marker_5s_5_8s' THEN marker_5s_5_8s_fraction
            END = greatest(marker_16s_fraction, marker_18s_fraction,
                marker_23s_28s_fraction, marker_5s_5_8s_fraction))
    )
);

COMMENT ON TABLE qiita.prep_sample_data_type_metric IS
    'Share of sampled reads per rRNA marker class, and the references classified against, '
    'for a data_type QC check. Python twins: qiita_common.qc_metrics.DataTypeMetrics, '
    'MarkerClass (dominant_class).';

-- migrate:down

DROP TABLE qiita.prep_sample_data_type_metric;
ALTER TABLE qiita.prep_sample_qc_check DROP CONSTRAINT prep_sample_qc_check_idx_check_key;
