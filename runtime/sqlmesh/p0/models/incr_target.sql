MODEL (
  name p0.incr_target,
  kind INCREMENTAL_BY_UNIQUE_KEY (
    unique_key (id)
  ),
  columns (
    id INTEGER,
    v VARCHAR
  )
);

SELECT id, v FROM iceberg.p0.source
