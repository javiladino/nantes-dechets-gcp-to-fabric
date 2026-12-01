-- BRONZE: tablas externas sobre GCS (los datos se quedan en el bucket, BigQuery solo los lee).
-- hive_partition_uri_prefix => la carpeta ingestion_date=YYYY-MM-DD se convierte en columna.
-- Se usa autodetect por simplicidad; en producción se declara el schema explícito.

CREATE OR REPLACE EXTERNAL TABLE `${project}.bronze.colonnes_apport_volontaire`
WITH PARTITION COLUMNS (ingestion_date DATE)
OPTIONS (
  format = 'NEWLINE_DELIMITED_JSON',
  uris = ['gs://${bucket}/raw/colonnes_apport_volontaire/*'],
  hive_partition_uri_prefix = 'gs://${bucket}/raw/colonnes_apport_volontaire'
);

CREATE OR REPLACE EXTERNAL TABLE `${project}.bronze.decheteries_ecopoints`
WITH PARTITION COLUMNS (ingestion_date DATE)
OPTIONS (
  format = 'NEWLINE_DELIMITED_JSON',
  uris = ['gs://${bucket}/raw/decheteries_ecopoints/*'],
  hive_partition_uri_prefix = 'gs://${bucket}/raw/decheteries_ecopoints'
);

CREATE OR REPLACE EXTERNAL TABLE `${project}.bronze.tonnages_decheteries`
WITH PARTITION COLUMNS (ingestion_date DATE)
OPTIONS (
  format = 'NEWLINE_DELIMITED_JSON',
  uris = ['gs://${bucket}/raw/tonnages_decheteries/*'],
  hive_partition_uri_prefix = 'gs://${bucket}/raw/tonnages_decheteries'
);
