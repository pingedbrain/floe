# Compactación de archivos chicos

Estado: la Lambda no compacta. Desde 0.2.0, Terraform programa `OPTIMIZE` y `VACUUM` de Athena una vez por día (`maintenance_enabled`). Esto explica por qué y cómo hacerlo a mano.

## Por qué aparecen archivos chicos

floe escribe **un data file por objeto de S3 y por día UTC** (un commit `fast_append` por objeto). CloudTrail entrega objetos cada ~5 minutos por región y por cuenta, así que:

- 288 objetos por día por región (12 por hora × 24).
- Cada objeto trae pocos eventos: un Parquet de unos KB a pocos MB.
- Con partición `day(event_time)`, un objeto que cruza medianoche genera 2 archivos. Es un caso menor.
- Resultado: cientos de archivos por día y región, miles por mes. Más archivos suele significar más requests de S3 y más metadata que leer por consulta (efecto de rendimiento a medir, no número verificado).

Cada snapshot también suma metadata (manifest list, manifests). Sin expirar snapshots, la historia crece sin límite.

## Opción 1: Athena (sin cluster)

Implementada en Terraform detrás de `maintenance_enabled` (ver `deploy/terraform/README.md`): EventBridge Scheduler ejecuta `ALTER TABLE ... SET TBLPROPERTIES ('vacuum_max_snapshot_age_seconds'=...)`, luego `VACUUM` diario y `OPTIMIZE ... REWRITE DATA USING BIN_PACK` también diario (activado por defecto desde 0.2.0).

Por qué no hace falta tocar Rust: la retención se fija con `ALTER TABLE` después de que el Lambda crea la tabla. Verificado en AWS con una tabla creada por iceberg-rust: Athena aceptó la propiedad y la guardó en el metadata como `history.expire.max-snapshot-age-ms` (600000 para el test). Los commits de floe siguieron funcionando después.

### Resultados del test efímero (2026-12-18, us-east-2)

Setup: Lambda arm64 de este commit, `batch_size=100`, batch window 30 s. 36 objetos pequeños (14401 registros) subidos uno por uno cada 35 s, así que cada objeto fue un commit y un snapshot. Retención de test 600 s.

| Momento | Snapshots | Archivos de datos | Filas | Eventos distintos |
|---|---|---|---|---|
| Tras la carga | 36 | 36 (2,995,063 bytes) | 14401 | 14401 |
| Tras `VACUUM` (scheduler) | 1 | 36 | 14401 | 14401 |
| Tras `OPTIMIZE` (scheduler) | 2 | 1 (829,163 bytes) | 14401 | 14401 |

Commit (`BatchCommitMs`, EMF): antes de mantenimiento p50 570 ms, n=38, max 722 ms. Después: n=3, p50 791 ms. La muestra posterior es demasiado chica para concluir nada.

Replay del mismo mensaje de S3 (mismo sequencer; el ledger usa `sha256(bucket|key|sequencer)`, así que volver a subir el objeto no prueba el ledger):

| Caso | Resultado | Filas (total / distintas) |
|---|---|---|
| Sin OPTIMIZE, ledger intacto | sin cambio | 14401 / 14401 |
| Sin OPTIMIZE, ledger vencido (control) | sin duplicado: el path determinístico sigue referenciado | 14401 / 14401 |
| Tras OPTIMIZE, ledger intacto | sin cambio: el ledger corta el replay | 14401 / 14401 |
| Tras OPTIMIZE, ledger vencido | **duplicado**: 391 filas del objeto (782 en total para ese objeto) | 14792 / 14401 |

**Hallazgo:** un replay con ledger vencido después de `OPTIMIZE` duplica el objeto. OPTIMIZE reescribe los archivos en paths nuevos, así que el path determinístico ya no está en la tabla y no se detecta como ya referenciado. `count(distinct event_id)` no lo muestra; hay que mirar `count(*)` o `_floe_source_key`. Esto fue un gap real del diseño (medido antes del fix, ver abajo). Fix aplicado: las entradas del ledger ya no vencen. Probado localmente con RustFS y el REST catalog; no re-ejecutado en AWS.

Lo que no se rompió: la ingesta siguió funcionando después de VACUUM y OPTIMIZE (un objeto nuevo sumó sus 384 filas).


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
  --database-name floe \
  --table-name cloudtrail \
  --table-optimizer-configuration '{"roleArn":"arn:aws:iam::123456789012:role/my-optimizer-role","enabled":true,"retentionConfiguration":{"icebergConfiguration":{"snapshotRetentionPeriodInDays":7,"numberOfSnapshotsToRetain":3,"cleanExpiredFiles":true}}}' \
  --type retention
```

Referencia: [Enabling snapshot retention optimizer](https://docs.aws.amazon.com/glue/latest/dg/enable-snapshot-retention.html). No lo aplicamos en AWS.

## Ledger sin TTL (fix del replay tras OPTIMIZE)

Las entradas del ledger no vencen: se quitó el TTL de DynamoDB (`ttl` deshabilitado en Terraform, sin `FLOE_LEDGER_TTL_DAYS`). El path determinístico del Parquet solo protege mientras el archivo sigue referenciado en la tabla, y OPTIMIZE lo reemplaza por otro path; con la entrada del ledger todavía presente, el replay se corta en el ledger.

- Costo: estimación, no medida. Unos 100k ítems chicos por año para una cuenta típica.
- Antes del fix, en AWS: un replay con entrada vencida después de OPTIMIZE duplicó el objeto (tabla de arriba). Ese dato queda como historia.
- Caso residual, no corregido: un objeto cuyo commit se hizo pero cuya entrada quedó pendiente (crash entre commit y `complete`). Si OPTIMIZE reescribe ese archivo antes del reintento, desde 0.2.0 el reintento encuentra la entrada borrada del path viejo en el snapshot actual y no duplica (probado localmente con pyiceberg, no con Athena). Si otro OPTIMIZE descarta ese manifest antes del reintento, duplica.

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
