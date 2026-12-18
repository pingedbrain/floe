# Compactación de archivos chicos

Estado: documentado, no implementado (TODO 11). floe no compacta: esto explica cómo hacerlo con lo que AWS y Iceberg ya dan.

## Por qué aparecen archivos chicos

floe escribe **un data file por objeto de S3 y por día UTC** (un commit `fast_append` por objeto). CloudTrail entrega objetos cada ~5 minutos por región y por cuenta, así que:

- 288 objetos por día por región (12 por hora × 24).
- Cada objeto trae pocos eventos: un Parquet de unos KB a pocos MB.
- Con partición `day(event_time)`, un objeto que cruza medianoche genera 2 archivos. Es un caso menor.
- Resultado: cientos de archivos por día y región, miles por mes. Más archivos suele significar más requests de S3 y más metadata que leer por consulta (efecto de rendimiento a medir, no número verificado).

Cada snapshot también suma metadata (manifest list, manifests). Sin expirar snapshots, la historia crece sin límite.

## Opción 1: Athena (sin cluster)

Athena expone la compactación de Iceberg como `OPTIMIZE`:

```sql
OPTIMIZE floe.cloudtrail REWRITE DATA USING BIN_PACK;
-- Solo una partición (día), que es lo barato:
OPTIMIZE floe.cloudtrail REWRITE DATA USING BIN_PACK
WHERE event_time >= TIMESTAMP '2026-12-17 00:00:00' AND event_time < TIMESTAMP '2026-12-18 00:00:00';
```

- Solo `BIN_PACK`. Reescribe archivos al tamaño objetivo `write.target-file-size-bytes` (≈128 MB por defecto). Para ordenar (`sort order`) hace falta Spark.
- Es transaccional y solo aplica a tablas Iceberg. También mergea delete files (floe no genera ninguno).
- Ajustes por tabla con `optimize_*` (por ejemplo `optimize_rewrite_data_file_threshold`) en `CREATE TABLE` o `ALTER TABLE`.
- Costo: se cobra por los datos escaneados por la query de `OPTIMIZE`, más las requests a S3 de leer y escribir. Por eso conviene acotarlo con `WHERE` por día, y correrlo sobre días ya cerrados (así no compite con la ingesta: el commit concurrente de Iceberg reintenta, pero conviene evitar el choque).

## Opción 2: Spark (EMR o Glue) con pyiceberg/Spark

Para sort order o para volúmenes grandes, el procedimiento de Iceberg en Spark:

```sql
CALL floe.system.rewrite_data_files(
  table => 'floe.cloudtrail',
  where => 'event_time >= TIMESTAMP ''2026-12-17 00:00:00'' AND event_time < TIMESTAMP ''2026-12-18 00:00:00''',
  options => map('target-file-size-bytes', '134217728')
);
```

Con pyiceberg no hay un `rewrite_data_files` equivalente al momento de escribir esto: para una compactación chica se puede leer la partición con `scan(row_filter=...)`, reescribir con `append`/`overwrite` y dejar que el snapshot viejo expire. Es más código propio; usarlo solo si Athena no alcanza. Verificar la API de pyiceberg antes de adoptarla.

## Snapshot expiration

Compactar no borra los archivos viejos: siguen referenciados por snapshots anteriores (time travel). Hay que expirarlos:

- Athena: `VACUUM floe.cloudtrail;` expira snapshots y borra archivos huérfanos. Requiere Athena engine v3. Retención por la propiedad `vacuum_max_snapshot_age_seconds` (por defecto 5 días). Después de `VACUUM` no se puede hacer time travel a los snapshots expirados.
- Spark: `CALL floe.system.expire_snapshots(table => 'floe.cloudtrail', older_than => TIMESTAMP '…', retain_last => 5)`.
- Propiedades de política en la tabla: `history.expire.max-snapshot-age-ms` y `history.expire.min-snapshots-to-keep`.

## Opción 3: mantenimiento administrado (Glue)

El table optimizer del Glue Data Catalog corre compactación, expiración y limpieza de huérfanos sobre tablas Iceberg registradas en el catálogo de la misma cuenta y región. Se configura por tabla. Es la opción sin código, a evaluar cuando la tabla esté en producción (no lo probamos todavía).

Expiración de snapshots con el optimizer de retención de Glue (no está en Terraform: floe crea la tabla en runtime, así que un `aws_glue_catalog_table_optimizer` no puede referenciarla). Correrlo una vez que la tabla existe, con un rol que tenga permisos sobre la tabla:

```bash
aws glue create-table-optimizer \
  --catalog-id 123456789012 \
  --database-name floe_e2e \
  --table-name cloudtrail \
  --table-optimizer-configuration '{"roleArn":"arn:aws:iam::123456789012:role/my-optimizer-role","enabled":true,"retentionConfiguration":{"icebergConfiguration":{"snapshotRetentionPeriodInDays":7,"numberOfSnapshotsToRetain":3,"cleanExpiredFiles":true}}}' \
  --type retention
```

Referencia: [Enabling snapshot retention optimizer](https://docs.aws.amazon.com/glue/latest/dg/enable-snapshot-retention.html). No lo aplicamos en AWS.

## Cuándo compactar

- Después de cerrar cada día, una vez por día, sobre la partición de ayer. No durante la ingesta del día.
- Umbral sugerido: compactar cuando una partición tenga más de ~50 archivos o más de ~1 GB con archivos de menos de 16 MB. Número a validar con el benchmark (TODO 9).
- Expirar snapshots semanalmente con `retain_last` alto para no romper rollbacks.

## Costo (a medir)

No hay números verificados aquí. Lo que hay que medir en el benchmark:

- Requests de S3 por compactación (lectura de N archivos + escritura de M) y bytes escaneados por el `OPTIMIZE`.
- Tiempo de consulta de Athena antes y después, sobre la misma ventana.
- Costo de retención de snapshots antes y después de `VACUUM`.

Precios de Athena y S3 no están en este documento: tomarlos de la página de precios vigente al momento de decidir.

## Pendiente

- Decidir si compactar con `OPTIMIZE` manual o con el table optimizer de Glue.
- Medir con el benchmark (TODO 9) antes de automatizar.
- floe-compact (v2 del diseño) queda como opción si ninguna de las anteriores alcanza.
