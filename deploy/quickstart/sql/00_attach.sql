-- Attach the Iceberg REST catalog (Lakekeeper, warehouse `cdc`). Lakekeeper
-- vends short-lived S3 credentials for the lake bucket, so no S3 secret is
-- needed here. Every other file in this directory runs after this one.
INSTALL iceberg; LOAD iceberg;
INSTALL httpfs;  LOAD httpfs;
ATTACH 'cdc' AS lake (
  TYPE iceberg,
  ENDPOINT 'http://lakekeeper:8181/catalog',
  AUTHORIZATION_TYPE 'none'
);
