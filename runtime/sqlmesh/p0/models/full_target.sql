MODEL (
  name p0.full_target,
  kind FULL,
  columns (
    id INTEGER,
    v VARCHAR
  )
);

SELECT id, v FROM iceberg.p0.source
