-- The measurements behind a `data_type` QC row: one row per check, replaced with it.

-- migrate:up

-- Target of the composite FK below, which pins a metric row to a `data_type` check.
ALTER TABLE qiita.prep_sample_qc_check
    ADD CONSTRAINT prep_sample_qc_check_idx_check_key UNIQUE (idx, "check");

CREATE TABLE qiita.prep_sample_data_type_metric (
    qc_check_idx     BIGINT PRIMARY KEY,
    "check"          TEXT NOT NULL DEFAULT 'data_type',
    n_sampled        INTEGER NOT NULL,
    marker_16s_n     INTEGER NOT NULL,
    marker_18s_n     INTEGER NOT NULL,
    marker_23s_28s_n INTEGER NOT NULL,
    marker_5s_5_8s_n INTEGER NOT NULL,
    unclassified_n   INTEGER NOT NULL,
    rfam_release     TEXT NOT NULL,
    model_sha256     TEXT NOT NULL,

    CONSTRAINT prep_sample_data_type_metric_check_is_data_type CHECK ("check" = 'data_type'),
    FOREIGN KEY (qc_check_idx, "check")
        REFERENCES qiita.prep_sample_qc_check (idx, "check") ON DELETE CASCADE,
    CONSTRAINT prep_sample_data_type_metric_n_sampled_positive CHECK (n_sampled > 0),
    CONSTRAINT prep_sample_data_type_metric_rfam_release_format CHECK (
        rfam_release ~ '^[0-9]+\.[0-9]+$'
    ),
    CONSTRAINT prep_sample_data_type_metric_model_sha256_format CHECK (
        model_sha256 ~ '^[0-9a-f]{64}$'
    ),
    CONSTRAINT prep_sample_data_type_metric_counts_nonnegative CHECK (
        marker_16s_n >= 0 AND marker_18s_n >= 0 AND marker_23s_28s_n >= 0
        AND marker_5s_5_8s_n >= 0 AND unclassified_n >= 0
    ),
    CONSTRAINT prep_sample_data_type_metric_counts_sum_to_n_sampled CHECK (
        marker_16s_n + marker_18s_n + marker_23s_28s_n + marker_5s_5_8s_n + unclassified_n
            = n_sampled
    )
);

COMMENT ON TABLE qiita.prep_sample_data_type_metric IS
    'Sampled reads per rRNA marker class, and the Rfam release and model sha256 they were '
    'classified with, for a data_type QC check. Python twins: '
    'qiita_common.qc_metrics.DataTypeMetrics, MarkerClass (the <class>_n columns).';

-- migrate:down

DROP TABLE qiita.prep_sample_data_type_metric;
ALTER TABLE qiita.prep_sample_qc_check DROP CONSTRAINT prep_sample_qc_check_idx_check_key;
