# floe — ETL serverless en Rust: logs de AWS → Iceberg

> Documento de diseño · v0.1 · diciembre 2026
> Estado: propuesta, todavía sin código

---

## 1. Resumen

**floe** es un conjunto de Lambdas en Rust, open source, que toma los logs que AWS deja en S3 (CloudTrail primero; después VPC Flow Logs, ALB y S3 access logs), los convierte a Parquet y los registra en una tabla **Apache Iceberg**. El catálogo puede ser S3 Tables, Glue o cualquier catálogo REST.

**El argumento:** hacer lo mismo que Security Lake o Firehose sin pagar por GB (medido contra Firehose: mucho más barato con archivos grandes, parejo con archivos chicos; ver `benchmark.md`), sin depender de un servicio administrado y con un benchmark público y reproducible que lo demuestre. A diferencia de Matano, que necesitaba la JVM para hacer el commit a Iceberg, floe es **Rust de punta a punta**.

**El nombre:** un *floe* es un témpano chico que flota a la deriva. Es un pedazo de iceberg (el formato) que viaja con el flujo (el streaming de eventos). Es corto y sirve como nombre de binario (`floe-ingest`, `floe-commit`).
Alternativas: `trailberg`, `calving` (cuando un glaciar suelta un iceberg), `ferroflow`.
**Antes de elegir, chequear disponibilidad en crates.io, en GitHub y en el registry de Terraform.**

### No-objetivos (v1)
- Normalizar a OCSF. Puede venir después como feature opcional; el MVP es "CloudTrail tal cual, tipado".
- Consultar datos. Para eso están Athena, DuckDB y Trino.
- Ser multi-cloud.

---

## 2. Contexto y comparación de costos

| Opción | Costo por GB (lista, us-east-1) | Notas |
|---|---|---|
| Security Lake | $0.75 (ingesta CloudTrail) + $0.035 (normalización) = **$0.785** | Incluye OCSF, multi-cuenta y suscriptores. S3, Glue, Lambda y demás se cobran aparte |
| Firehose → Iceberg | **$0.045 a $0.075** | Corregido el 19/12/2026: para Iceberg no hay redondeo a 5 KB (página de precios de Firehose). La lista de precios de us-east-2 muestra las dos tarifas. Necesita una Lambda que lea S3 y alimente Firehose |
| CloudWatch unified data management (dic. 2025) | $0.25 (entrega de CloudTrail a CloudWatch Logs) + ingesta de CloudWatch Logs | Expone los logs como tablas Iceberg en S3 Tables administradas, sin cargo extra de storage. **Es el competidor administrado más directo** |
| floe (Rust, arm64) | Depende del tamaño de los objetos (ver abajo) | Cobra por objeto y por commit: cómputo, requests de SQS, DynamoDB, S3 y Glue |

> Dato de contexto: **CloudTrail Lake no acepta clientes nuevos desde el 31/05/2026**. AWS recomienda CloudWatch como reemplazo.

floe no cobra por GB sino **por objeto y por commit**, así que no hay un único $/GB: depende sobre todo del tamaño de los objetos. Con los precios de lista de us-east-2 (sin storage, Athena ni free tiers; `bench/cost_model.py` marca qué está medido y qué es supuesto):

| Caso | USD por millón de objetos | USD por mes, con el polling de SQS |
|---|---|---|
| 288 objetos por día, un objeto por commit | 33.7 | 0.40 |
| 288.000 objetos por día, 100 por commit | 8.7 | 75.01 |

Con un objeto por commit, eso equivale a unos $0.67 por GB sin comprimir si cada objeto trae 50 KB de JSON y a $0.024 si trae 1,4 MB. Con objetos de menos de ~45 KB sin comprimir, de a uno por commit, Security Lake no es más caro.

Corregido el 19/12/2026: la versión anterior daba un solo número por GB y usaba $1.25 por millón de escrituras de DynamoDB (son $0.625). La estimación previa al benchmark contaba solo el cómputo del parseo. Python no se midió.

Supuestos de la estimación previa: Rust procesa ~30 MB/s y Python ~6 MB/s, sin comprimir, con 1.769 MB de memoria (1 vCPU) en arm64.
Hay una referencia pública que hace casi lo mismo (stream de 1 GB de logs JSON comprimidos desde S3, descomprimir y parsear): Rust y Go tardan **~2 s**, Python **~12 s** (~6x), y los cold starts promedian ~30 ms en Rust contra ~325 ms en Python (scanner.dev). Ese benchmark no escribe Parquet ni hace commits, así que el nuestro va a dar números más bajos.

### 2.1 Competencia directa

| Proyecto | Qué es | Estado (dic. 2026) | Diferencia con floe |
|---|---|---|---|
| **Matano** (matanolabs/matano) | SIEM open source para AWS (YC W23): Rust + Lambda + Iceberg, con ingesta, normalización (ECS), detecciones y alertas | **Sin mantenimiento**: último commit el 08/01/2025, docs caídas (issue de dic. 2025), 55 issues abiertos, ~1.7k estrellas. CB Insights lo marca "Acquired", sin confirmar | Matano quiso ser un SIEM completo. floe hace **una sola cosa**: ingesta a Iceberg, con benchmark público. Leer su código de parseo (`lib/rust`) antes de diseñar el nuestro |
| **CloudWatch unified data management** | Servicio administrado de AWS: logs → tablas Iceberg en S3 Tables | GA desde diciembre de 2025 | Cobra por GB de entrega e ingesta y te ata a CloudWatch. floe corre sobre los logs que ya están en S3, a costo de cómputo |
| **Security Lake** | Servicio administrado: ingesta + OCSF + multi-cuenta | GA | Mucho más caro por GB; incluye normalización |
| **oxbow** | Lambdas en Rust: eventos de S3 → Delta Lake | Activo | Escribe Delta, no Iceberg. Es referencia, no competencia |

**Lo que aprendimos del código de Matano:** el parseo y la escritura de Parquet estaban en Rust, pero **el commit a Iceberg corría en Kotlin sobre la JVM** (`lib/java/.../IcebergMetadataWriter.kt`), porque en 2023 iceberg-rust no podía escribir. Su pipeline (`data_batcher` → `transformer` → `lake_writer` → commit en JVM) es casi igual al split ingest/commit de floe. **Diferencial de floe: Rust de punta a punta, sin JVM**, con commits mediante `fast_append` de iceberg-rust.

Qué reusamos (Apache 2.0, manteniendo el aviso): el mapeo de campos de CloudTrail, la deduplicación por `sequencer`, la detección de la fuente por key de S3 y la lista de tareas de mantenimiento (`ExpireSnapshots`, `RewriteManifests`). Qué no reusamos: `arrow2` (deprecado), VRL y ECS (eso es la parte de SIEM), y Avro como formato intermedio.

**Lectura:** la demanda existe (las estrellas de Matano lo prueban) y el hueco open source quedó libre. El riesgo es que AWS lo cubra de forma administrada con CloudWatch. Por eso el benchmark tiene que incluir a CloudWatch.

**Conclusión honesta:** contra servicios que cobran por GB, una Lambda gana cuando los archivos son grandes. Con archivos de unos 22 KB, Firehose costó lo mismo o un poco menos (medido el 22/12/2026, `benchmark.md`). Contra Security Lake no se midió. Contra Python, Rust gana en latencia, memoria y cold start, pero en plata ahorra centavos o pocos dólares. El valor del proyecto está en hacerlo bien: commits concurrentes, archivos chicos, idempotencia, compactación y un benchmark serio.

---

## 3. Investigación del ecosistema Rust

### 3.1 Runtime y AWS

| Crate / herramienta | Uso | Notas |
|---|---|---|
| `lambda_runtime` + `aws_lambda_events` | Runtime de Lambda y tipos de eventos (SQS, S3) | Oficiales (awslabs/aws-lambda-rust-runtime) |
| `cargo-lambda` | Build cruzado a arm64, `cargo lambda watch` para correr local, `cargo lambda deploy` | Genera `bootstrap.zip` para `provided.al2023` |
| `aws-config`, `aws-sdk-s3`, `aws-sdk-sqs`, `aws-sdk-dynamodb` | SDK oficial | Usar `behavior-version-latest` |
| `tokio` | Runtime async | iceberg-rust dejó smol y solo soporta tokio |
| `tracing` + `tracing-subscriber` (JSON) | Logs estructurados en CloudWatch | Con `span` por archivo de S3 |
| `mimalloc` | Allocator global | Suele ganar entre 5 y 15% en cargas de parseo; medirlo |

### 3.2 Descompresión
- **`flate2`** con backend **`zlib-rs`**. CloudTrail entrega `.json.gz`. zlib-rs es Rust puro y rápido; `zlib-ng` es la alternativa en C.
- `async-compression` si se quiere hacer streaming del body de S3 sin bufferear todo. Para archivos de CloudTrail (normalmente < 10 MB) conviene bufferear entero: es más simple y más rápido.

### 3.3 Parseo JSON — la decisión más importante de performance

| Opción | Pros | Contras |
|---|---|---|
| `serde_json` | Estándar, robusto | El más lento |
| `simd-json` | 2–3x más rápido que serde_json según scanner.dev | Necesita buffer mutable; API un poco más incómoda |
| `sonic-rs` (ByteDance/cloudwego) | El más rápido en sus benchmarks, sobre todo con strings largos; compatible con serde | En aarch64 la ventaja sobre simd-json se achica (M1: empate); medir en Graviton |
| **`arrow-json` (`ReaderBuilder` / `Decoder`)** | Decodifica JSON **directo a `RecordBatch` columnar** con un tape decoder, sin pasar por structs intermedios | El esquema tiene que estar definido; los campos dinámicos (`requestParameters`) quedan como string |

**Recomendación:** probar dos caminos y quedarse con el que gane en el benchmark:
- **A:** `sonic-rs` para iterar `Records[]` sin copiar, más un builder de Arrow a mano.
- **B:** extraer los slices de cada record y pasarlos a `arrow_json::reader::Decoder`.

El B probablemente sea el más simple y más que rápido suficiente.

### 3.4 Formato columnar
- **`arrow`** (arrow-rs): `RecordBatch`, builders, esquema.
- **`parquet`** (arrow-rs): `ArrowWriter` con compresión **ZSTD** (nivel 3), row groups de ~128 MB y estadísticas por página para pruning.
- `object_store`: abstracción de S3/GCS/local. iceberg-rust 0.9 pasó a una arquitectura de storage basada en traits y se puede usar con `object_store`.

### 3.5 Iceberg — lo más importante (y el mayor riesgo)

**`iceberg`** (apache/iceberg-rust) es la implementación oficial de Apache. Al día de hoy:
- La última release es la **0.11** (verificado en el spike, dic. 2026). La 0.10 agregó `update_schema` (evolución de esquema), expiración de snapshots y la base para encriptación. Sigue siendo pre-1.0, **con breaking changes en cada release**.
- **La 0.11 requiere Rust 1.95** (fijado en `rust-toolchain.toml`).
- **El acceso a storage está en un crate aparte:** `iceberg-storage-opendal` (features `opendal-s3`, etc.). El catálogo REST falla si no se le pasa una `StorageFactory`: `RestCatalogBuilder::default().with_storage_factory(Arc::new(OpenDalResolvingStorageFactory::new()))`. iceberg 0.11 usa arrow/parquet **58**: fijar esas versiones para no tener dos `arrow` en el árbol de dependencias.
- La API de transacciones tiene **`fast_append`**: crea un manifest nuevo sin reescribir los existentes. Es justo lo que necesitamos para hacer append.
- Tiene módulo de writers: `ParquetWriterBuilder`, `DataFileWriterBuilder` y rolling writer. Generan `DataFile` con estadísticas listas para pasar a `fast_append`.
- Soporta metadata **V3** desde la 0.8.
- Catálogos: `iceberg-catalog-rest`, `iceberg-catalog-glue`, y (verificar el estado en la versión que se use) `iceberg-catalog-s3tables`.
- Dato del roadmap: están agregando **validación de snapshots para detectar conflictos de escritura**. Hasta que salga, el manejo de conflictos lo tenemos que resolver nosotros.

**Alternativas:**
- `iceberg-rust` (JanKaul): implementación no oficial con otra API. Menos adopción.
- `icepick`: cliente experimental con catálogo S3 Tables nativo (SigV4) y soporte WASM. Puede servir de referencia para el SigV4.

**Catálogos en AWS:**
1. **S3 Tables, endpoint REST directo:** `https://s3tables.<region>.amazonaws.com/iceberg`, nombre de firma SigV4 `s3tables`, warehouse = ARN del table bucket. AWS lo recomienda para acceso básico de lectura y escritura a un solo table bucket.
2. **Glue Iceberg REST:** `https://glue.<region>.amazonaws.com/iceberg`, firma `glue`. Recomendado si se integra con Lake Formation o con otros consumidores.
3. **Glue nativo (SDK):** con `iceberg-catalog-glue`. Es lo más probado y no necesita SigV4 en el cliente REST.

**Decisión v1:** usar **Glue nativo** sobre una tabla en S3 Tables (con la integración Glue ↔ S3 Tables) o sobre S3 común. Dejar el REST con SigV4 detrás de un feature flag.

### 3.6 Proyectos de referencia para leer el código
- **oxbow** (Buoyant Data, R. Tyler Croy, co-creador de delta-rs): colección de Lambdas en Rust que crean y mantienen tablas **Delta** a partir de eventos de S3. Es el patrón más parecido. Ver su manejo de locks con DynamoDB, la Lambda `group-events` y el SQS de ingesta.
- **otlp2parquet**: OTel → Parquet/Iceberg, con S3 Tables y despliegue en Lambda. Referencia directa para la parte de Iceberg.
- **kafka-delta-ingest** (Scribd): ingesta en streaming con commits exactly-once; vale para estudiar la idempotencia.

### 3.7 Testing y benchmark
| Herramienta | Uso |
|---|---|
| `cargo-nextest` | Runner de tests rápido y paralelo |
| `insta` | Snapshot tests (esquema Arrow, salida de Parquet como JSON) |
| `proptest` | Property tests del parser (JSON raro, unicode, campos nulos) |
| `testcontainers` (rs) | Levantar MinIO, LocalStack y un catálogo REST desde los tests |
| `criterion` (o `divan`) | Micro-benchmarks |
| **AWS Lambda Power Tuning** (Step Functions, alexcasalboni) | Barrido de memoria en Lambda real |
| `duckdb` (extensión iceberg) / `pyiceberg` | Verificar la tabla resultante de forma independiente |
| `cargo-llvm-cov` | Cobertura |
| `cargo-deny`, `cargo-audit` | Licencias y vulnerabilidades |

---

## 4. Arquitectura

### 4.1 Diagrama (v1)

```
 CloudTrail (org trail)
        │  .json.gz cada ~5 min por cuenta/región
        ▼
 ┌──────────────┐  S3 Event Notification (ObjectCreated)
 │  S3 bucket   │──────────────────────────────┐
 │  (raw logs)  │                              ▼
 └──────────────┘                       ┌─────────────┐  DLQ
                                        │ SQS (std)   │──────▶ floe-dlq
                                        │ batch window│
                                        │ 60–300 s    │
                                        └──────┬──────┘
                                               │ hasta N objetos por invocación
                                               ▼
                                   ┌───────────────────────┐
                                   │  λ floe-ingest (Rust)  │
                                   │  arm64, ~1.7 GB        │
                                   │  1. GET + gunzip       │
                                   │  2. parse → Arrow      │
                                   │  3. write Parquet      │
                                   │     → S3 (data/)       │
                                   │  4. emitir DataFile    │
                                   └──────────┬─────────────┘
                                              │ manifest de DataFiles (JSON)
                                              ▼
                                   ┌───────────────────────┐
                                   │ SQS FIFO (1 grupo)     │
                                   └──────────┬─────────────┘
                                              ▼
                                   ┌───────────────────────┐      ┌────────────────┐
                                   │ λ floe-commit (Rust)   │─────▶│ Catálogo       │
                                   │ concurrencia = 1       │      │ (Glue/S3Tables)│
                                   │ fast_append en lote    │      └────────────────┘
                                   └──────────┬─────────────┘
                                              ▼
                                   ┌───────────────────────┐
                                   │ DynamoDB floe-ledger   │  idempotencia
                                   └───────────────────────┘

 Compactación: la managed de S3 Tables, o λ floe-compact (v2) con EventBridge Scheduler
 Consulta: Athena / DuckDB / Trino / Spark
```

### 4.2 Por qué separar `ingest` de `commit`
El problema central de Iceberg con muchos escritores es que **cada commit es un compare-and-swap sobre el puntero de metadata**. Con decenas de Lambdas haciendo commit en paralelo hay conflictos, reintentos y una explosión de snapshots y manifests.

- `floe-ingest` escala horizontalmente. Solo escribe archivos Parquet, que es idempotente si el path es determinístico, y publica la lista de `DataFile`.
- `floe-commit` corre con **reserved concurrency = 1** y procesa una cola FIFO con un solo message group. Junta todo lo pendiente y hace **un `fast_append` por lote**: pocos snapshots y cero conflictos entre escritores propios.

**MVP alternativo (más simple):** una sola Lambda con concurrencia 1–2 que hace todo, más reintentos con backoff ante `CommitFailedException`. Alcanza hasta unos pocos cientos de GB por mes. Arrancar así y separar cuando el benchmark lo justifique.

### 4.3 Esquema de la tabla (CloudTrail)

Columnas tipadas para lo que se filtra seguido; los campos dinámicos quedan como JSON string.

| Columna | Tipo Iceberg | Origen |
|---|---|---|
| `event_id` | string (uuid) | `eventID` |
| `event_time` | timestamptz | `eventTime` |
| `event_version` | string | `eventVersion` |
| `event_source` | string | `eventSource` |
| `event_name` | string | `eventName` |
| `aws_region` | string | `awsRegion` |
| `source_ip_address` | string | `sourceIPAddress` |
| `user_agent` | string | `userAgent` |
| `user_identity` | struct<type, principal_id, arn, account_id, access_key_id, user_name, session_context…> | `userIdentity` |
| `error_code` / `error_message` | string | |
| `request_parameters` | string (JSON) | v2: tipo `variant` de V3 cuando iceberg-rust lo soporte |
| `response_elements` | string (JSON) | ídem |
| `additional_event_data` | string (JSON) | |
| `request_id`, `shared_event_id` | string | |
| `read_only`, `management_event` | boolean | |
| `event_type`, `event_category` | string | |
| `recipient_account_id` | string | |
| `resources` | list<struct<arn, account_id, type>> | |
| `tls_details` | struct | |
| `_floe_source_key` | string | Key del objeto S3 de origen (linaje) |
| `_floe_ingested_at` | timestamptz | |

- **Archivos Digest e Insights:** CloudTrail también deja en el bucket archivos de Digest (`.../CloudTrail-Digest/...`, para validar integridad) y de Insights (`.../CloudTrail-Insight/...`), con otro formato. v1: **detectarlos por la key de S3 y saltearlos de forma explícita** (con log y métrica), nunca mandarlos a la DLQ como si fueran archivos rotos. v2: tablas propias `cloudtrail_digest` y `cloudtrail_insights`, como hacía Matano (`data/managed/log_sources/aws_cloudtrail/tables/`).
- **Partición:** `day(event_time)` (hidden partitioning, nombre `event_day`). Implementado en febrero: un objeto que cruza medianoche se parte por día UTC, un Parquet por día bajo `event_day=YYYY-MM-DD/`, todos en un solo `fast_append`. Las tablas creadas antes siguen sin partición y no se migran. Idempotencia igual: path determinístico por día, replay = AlreadyReferenced. Verificado con pyiceberg (`verify.py`: spec, directorios y poda). Considerar `identity(recipient_account_id)` solo si hay muchas cuentas y las consultas filtran por cuenta.
- **Sort order:** `event_time`, `event_source`, `event_name` (mejora el pruning por estadísticas de Parquet).
- **Evolución de esquema:** CloudTrail agrega campos. Los desconocidos van a `_floe_extra` (JSON string) y no rompen la ingesta. Una alarma avisa cuando aparecen campos nuevos frecuentes.

### 4.4 Idempotencia y exactly-once
Las notificaciones de S3 y SQS son **at-least-once**. Las defensas:

1. **Path determinístico del Parquet:** `data/event_date=…/{sha256(source_key + etag)}.parquet`. Si se reprocesa, se sobrescribe el mismo archivo.
   - **Hallazgo del spike:** `fast_append` rechaza un path que la tabla ya referencia (`DataInvalid: Cannot add files that are already referenced by table`). Es una buena red de seguridad, pero **el Parquet ya se sobrescribió en S3 antes de que el commit lo rechace**. Si el reproceso genera contenido distinto (por ejemplo, otro `_floe_ingested_at`), el archivo commiteado queda con estadísticas que no le corresponden. Regla: **consultar el ledger *antes* de escribir el Parquet**, y tratar el error "already referenced" como "ya commiteado" (ack, no reintento).
2. **Ledger en DynamoDB:** `PK = sha256(bucket|key|etag)`, con el ETag sin comillas. Desde 0.2.0 la clave es el contenido del objeto y no el evento: una notificación en vivo y un backfill del mismo objeto comparten entrada. Hasta 0.1.0 era `sha256(bucket|key|sequencer)`; esas entradas no se reutilizan (ver el CHANGELOG). Una reescritura con otro contenido tiene otro ETag, así que se toma como objeto nuevo. Va con un `UpdateItem` condicional (`attribute_not_exists(pk) OR completed = false`) y sin TTL (las entradas no vencen; ver `docs/compaction.md`). `completed` pasa a `true` después del commit. Si la condición falla, es un duplicado y se descarta. Es el mismo patrón de Matano (`lib/rust/shared/src/duplicates_util.rs`, Apache 2.0): ~50 líneas, sin máquina de estados. El GET de la notificación usa `If-Match` con su ETag: si el objeto fue sobrescrito (412), el mensaje se ackea como `superseded` sin escribir ni commitear, porque la sobrescritura tiene su propia notificación. La entrada del ledger queda **pendiente**, no completada: si el contenido vuelve a ese ETag (A → B → A), la notificación de ese A todavía tiene que ingerirlo. Probado localmente, no en AWS.
3. **Snapshot summary:** cada commit guarda en las propiedades del snapshot (`set_snapshot_properties`) un rango o hash de lo que commiteó. Si DynamoDB y el catálogo quedan desincronizados (un crash entre los dos), se reconcilia leyendo los snapshots.

### 4.5 Archivos chicos y compactación
CloudTrail genera muchos archivos chicos (uno cada ~5 min por cuenta y región). Las mitigaciones, en orden:
1. **Batching en SQS:** `MaximumBatchingWindowInSeconds` = 60–300 y batch size alto, para que cada invocación junte decenas de objetos y escriba **un solo Parquet** más grande.
2. **Commits en lote** en `floe-commit`.
3. **Compactación:**
   - Si se usa **S3 Tables**, la compactación administrada viene incluida (tiene costo por objeto y por GB procesado; incluirlo en el benchmark).
   - Si se usa S3 común: `floe-compact` (v2), que reescribe los archivos de una partición del día anterior con la acción de rewrite (verificar el soporte en iceberg-rust) o, como fallback, con Athena `OPTIMIZE ... REWRITE DATA`.
4. **Expiración de snapshots** (soportada desde iceberg-rust 0.10) en un schedule diario.

### 4.6 Límites de Lambda
- Timeout máximo de 15 min: con ~30 MB/s se procesan ~27 GB por invocación. Sobra para CloudTrail.
- Memoria: el pico es el batch de Arrow más el buffer del Parquet. Hacer flush por tamaño (ej. 256 MB) con rolling writer.
- `/tmp` no se usa: todo en memoria y multipart upload a S3.

---

## 5. Estructura del repo

```
floe/
├── Cargo.toml                  # workspace
├── crates/
│   ├── floe-cloudtrail/              # puro, sin AWS: esquemas Arrow, parsers, conversión
│   │   ├── src/sources/
│   │   │   ├── cloudtrail.rs
│   │   │   ├── vpc_flow.rs     # v2
│   │   │   └── alb.rs          # v2
│   │   ├── src/schema.rs
│   │   └── tests/fixtures/     # .json.gz sintéticos
│   ├── floe-sink/              # Parquet writer + Iceberg (catálogos, commit)
│   ├── floe/            # binarios: floe-ingest, floe-commit, floe-compact
│   ├── floe-cli/               # correr local, backfill de un prefijo histórico, inspección
│   └── floe-gen/               # generador sintético de CloudTrail realista (tests + bench)
├── bench/
│   ├── criterion/              # micro-benchmarks
│   ├── python-baseline/        # la misma lógica en Python (pyarrow + orjson + pyiceberg)
│   ├── harness/                # scripts que corren el macro bench y juntan métricas
│   └── results/                # CSV + notebooks/gráficos versionados
├── deploy/
│   ├── terraform/
│   │   ├── modules/floe/       # módulo publicable en el Terraform Registry
│   │   └── examples/{s3tables,glue}/
│   └── localstack/             # docker-compose para el e2e local
├── tests/e2e/                  # tests e2e (local y AWS)
└── .github/workflows/
```

**Principio:** `floe-cloudtrail` no importa nada de AWS ni de tokio. Así es testeable de forma determinística, el benchmark de CPU queda aislado y se puede reusar como librería o desde el CLI.

---

## 6. Despliegue

### 6.1 Build
```bash
cargo lambda build --release --arm64 --bin floe-ingest --bin floe-commit --output-format zip
```
- Target: `aarch64-unknown-linux-gnu`, runtime `provided.al2023`, arquitectura `arm64` (Graviton, ~20% más barato por GB-s).
- Profile release: `lto = "fat"`, `codegen-units = 1`, `panic = "abort"`, `strip = true`. Evaluar `target-cpu=neoverse-n1` (Graviton2) o `neoverse-v1` (Graviton3) para que `sonic-rs` y `simd-json` aprovechen NEON, sin olvidar que Lambda no garantiza la generación de Graviton.

### 6.2 Infra (Terraform)
El módulo `floe` crea:
- Las notificaciones del bucket de origen (o EventBridge si el bucket ya tiene notificaciones).
- SQS estándar con su DLQ, SQS FIFO para commits y redrive policy.
- Lambdas `floe-ingest` (concurrencia máxima configurable) y `floe-commit` (reserved concurrency = 1).
- Tabla DynamoDB `floe-ledger` on-demand, sin TTL.
- Table bucket de S3 Tables + namespace + tabla, o base de datos de Glue + tabla.
- Roles IAM de mínimo privilegio (lectura del prefijo de origen, escritura del warehouse, `s3tables:*` o `glue:*` acotados).
- Alarmas de CloudWatch: DLQ > 0, edad del mensaje más viejo en SQS, errores de commit y archivos sin commitear con más de X minutos.
- Ejemplos: `examples/s3tables` y `examples/glue`.

### 6.2b Fuentes de eventos (0.2.0)
El bucket de origen puede ser uno que creó floe o uno existente (`source_bucket`). Con uno existente, `source_events` elige cómo llegan los eventos a la cola:
- `sns`: la cola se suscribe a un topic que ya recibe las notificaciones del bucket, con entrega cruda.
- `eventbridge`: una regla de EventBridge sobre el bucket y el prefijo. No toca las notificaciones, pero EventBridge tiene que estar habilitado en el bucket.
- `s3`: Terraform es dueño de las notificaciones y **reemplaza las existentes**: `aws_s3_bucket_notification` no tiene modo aditivo.

El handler acepta notificaciones de S3 (SQS, o SNS con entrega cruda) y eventos "Object Created" de EventBridge. Solo la clave de S3 viene URL-encoded. Los permisos de lectura son el prefijo de origen en IAM, y la cuenta ajena se lee con una sentencia en la bucket policy del dueño, sin assume-role. El caso entre cuentas no está probado en AWS. `eventbridge` y `s3` son de la misma cuenta, y eso no se valida en el plan.

### 6.3 CI/CD (GitHub Actions)
1. `ci.yml`: fmt, clippy (`-D warnings`), nextest, cargo-deny y cobertura.
2. `e2e-local.yml`: levanta docker-compose (LocalStack + MinIO + catálogo REST) y corre `tests/e2e --features local`.
3. `e2e-aws.yml` (manual, o nightly en `main`): OIDC a una **cuenta sandbox**, `terraform apply` en un workspace efímero `e2e-${run_id}`, tests y `terraform destroy` siempre (`if: always()`).
4. `release.yml` (implementado en 0.2.0): con un tag `v*`, el zip arm64 de la Lambda y el CLI para linux x86_64, linux arm64 y macOS arm64, más `SHA256SUMS`, adjuntos a un prerelease en borrador. Sin attestations ni publicación de crates todavía.
5. `bench.yml` (manual): corre el macro bench en AWS y commitea los resultados a `bench/results/`.

---

## 7. Testing — cómo verificar que funciona bien

La pirámide, de abajo hacia arriba:

### 7.1 Unit (floe-cloudtrail)
- **Golden tests con `insta`:** para cada fixture sintético (management event, data event de S3, evento de error, AssumeRole, eventos con `requestParameters` enormes, eventos con campos que no conocemos), comparar el `RecordBatch` resultante serializado.
- **Property tests (`proptest`):** generar records con campos opcionales ausentes o nulos, unicode, strings vacíos, timestamps extremos y números fuera de rango. Invariantes: nunca panic, `rows_out == records_in`, todo `event_id` aparece una vez.
- **Round-trip:** JSON → Arrow → Parquet → leer → comparar campo por campo con el JSON original (canonicalizado).

### 7.2 Integración (floe-sink) con `testcontainers`
- RustFS (S3 compatible) más un catálogo REST de Iceberg (la imagen `apache/iceberg-rest-fixture`). **Las imágenes de MinIO ya no se pueden bajar de Docker Hub ni de quay.io** (verificado en dic. 2026). El bucket se crea con `curl -X PUT --aws-sigv4 "aws:amz:us-east-1:s3" -u admin:password http://localhost:9000/warehouse`. Setup funcionando en `spikes/fast-append/docker-compose.yml`.
- Tests: crear la tabla, hacer un `fast_append` de N archivos, leer con iceberg-rust **y con DuckDB/pyiceberg** (un lector independiente es clave para no autoengañarse) y verificar conteos, esquema y estadísticas por columna.
- **Concurrencia:** M tasks haciendo commit a la vez → todas terminan, no se pierde ningún archivo y la cantidad de snapshots es la esperada.

### 7.3 E2E local (docker-compose)
LocalStack (S3, SQS, Lambda, DynamoDB) + RustFS + catálogo REST. Flujo:
1. `floe-gen` genera K archivos `.json.gz` con layout real de CloudTrail (`AWSLogs/<acct>/CloudTrail/<region>/YYYY/MM/DD/…`) y un manifiesto con los `event_id` esperados.
2. Los sube al bucket, que dispara las notificaciones.
3. Espera (con polling y timeout) a que la cola esté vacía y el ledger tenga todo `COMMITTED`.
4. **Verificación con DuckDB:**
   - `count(*) == esperado`
   - `count(distinct event_id) == count(*)` (sin duplicados)
   - el set de `event_id` es igual al manifiesto (sin pérdidas)
   - una muestra de 100 eventos comparada campo por campo contra el JSON original

### 7.4 E2E en AWS real (sandbox efímero)
Los mismos asserts que el local, más escenarios que solo existen en AWS:

| Escenario | Qué se verifica |
|---|---|
| **Happy path** | 10k archivos sintéticos → 0 pérdidas, 0 duplicados, DLQ vacía |
| **Replay** | Re-enviar las mismas notificaciones → el conteo no cambia (idempotencia) |
| **Archivo veneno** | Un gzip corrupto y un JSON inválido → terminan en la DLQ tras N intentos; el resto sigue |
| **Ráfaga** | 50k archivos en 1 minuto → sin throttling no manejado; latencia p99 de punta a punta < X min |
| **Crash entre write y commit** | Inyectar un fallo (feature flag `FLOE_FAULT=after_write`) → el próximo commit recupera; no quedan huérfanos sin registrar |
| **Conflicto externo** | Otro escritor (Athena `INSERT`) hace commit en paralelo → floe reintenta y no pierde datos |
| **Evolución de esquema** | Eventos con un campo nuevo → van a `_floe_extra`, la ingesta no se rompe y salta la alarma |
| **Consultable** | Athena y DuckDB leen la tabla, con partition pruning visible en el plan |
| **Trail real (smoke)** | Un trail real en la cuenta sandbox, 30 min de actividad generada (`aws s3 ls` en loop, etc.) → los eventos aparecen en la tabla |

Reportar al final del job: archivos, eventos, duración de punta a punta, GB-s consumidos y costo estimado.

---

## 8. Benchmark — la pieza que da visibilidad

### 8.1 Preguntas que tiene que responder
1. ¿Cuántos MB/s (sin comprimir) procesa floe por vCPU, y cuánto cuesta por TB?
2. ¿Cuál es la memoria óptima (curva costo/latencia)?
3. ¿Cuánto mejora contra la misma lógica en Python?
4. ¿Cuánto cuesta de verdad contra Firehose → Iceberg, contra CloudWatch unified data management y contra Security Lake con el mismo dataset?
5. ¿Qué parte del costo total es cómputo, cuál requests de S3, cuál compactación y cuál catálogo?

### 8.2 Dataset
- `floe-gen` con una **distribución realista**: ~70% management events y ~30% data events, con una mezcla de `eventSource` sacada de logs de CloudTrail reales (anonimizados, ya no versionados), tamaños de `requestParameters` con cola larga y archivos de 50 KB a 20 MB comprimidos.
- Tamaños: 1 GB, 10 GB y 100 GB sin comprimir. **Fijar la semilla** y publicar el generador, para que cualquiera reproduzca el benchmark.

### 8.3 Micro (criterion, en una instancia c7g para simular Graviton)
Etapas por separado, en MB/s:
- gunzip
- parseo: `serde_json` vs `simd-json` vs `sonic-rs` vs `arrow-json` Decoder
- construcción del `RecordBatch`
- escritura de Parquet (Snappy vs ZSTD-1 vs ZSTD-3)
- con y sin `mimalloc`

### 8.4 Macro (Lambda real)
- **Barrido de memoria** con AWS Lambda Power Tuning: 512, 1024, 1769, 2048, 3008, 4096 y 10240 MB.
- Métricas por corrida (10 corridas, frías y calientes): duración, `Max Memory Used`, init duration, MB/s, **GB-s por GB procesado** y **$ por TB**.
- Mismo barrido para el **baseline en Python** (`orjson` + `pyarrow` + `pyiceberg`, misma lógica y mismo esquema).
- **Firehose:** el mismo dataset vía una Lambda forwarder → Firehose → tabla Iceberg. Medir la factura real con Cost Explorer y tags de costo.
- **Security Lake:** no hace falta correrlo. Se calcula con precio de lista sobre el mismo volumen (documentar que es un cálculo y no una medición).

### 8.5 Costo total de punta a punta (lo que realmente importa)
`costo_total = cómputo Lambda + requests (SQS, S3 GET/PUT) + DynamoDB + compactación + catálogo + storage`
Medirlo con **tags de costo** (`floe:bench-run=<id>`) y esperar las 24–48 h que tarda Cost Explorer. Publicar la tabla real, no la estimada.

### 8.6 Publicación
- `bench/results/YYYY-MM-DD/` con CSV crudos, la config exacta (commit SHA, región, versiones) y gráficos.
- Gráficos clave: (a) curva memoria vs costo por TB (Rust vs Python), (b) barras de $/TB contra Firehose y Security Lake, (c) desglose del costo total.
- Un post de blog o charla. Encaja con lo que ya hiciste en Nerdearla y en Data Engineering Argentina.

---

## 8.6b Decisión: un commit por lote SQS (18/12/2026)
El benchmark efímero (docs/benchmark.md) refutó "los conflictos son raros": un `fast_append` por objeto con hasta 10 Lambdas sobre la misma tabla dio 5,3 obj/min con 100 objetos y, con 1000, 693 `CatalogCommitConflicts`, 266 mensajes a DLQ y 181 objetos nunca comprometidos. Cambios:
- **Un commit por invocación:** se escriben todos los objetos del lote (claim, GET, Parquet con path determinístico) y se hace un único `fast_append`; después `complete` por objeto. Si el commit dice "already referenced", se descartan esos archivos y se reintenta con el resto: el replay de cualquier subconjunto no duplica.
- **Pocos escritores:** ESM `scaling_config.maximum_concurrency = 2` (mínimo de AWS), `batch_size = 100`, ventana 30 s, timeout 300 s; la visibilidad de la cola sigue siendo 6 × (timeout + ventana).
- **Reintentos de iceberg-rust, no propios** (reemplazado por §8.8: el bucle ahora es de floe, con las mismas propiedades)**:** `Transaction::commit` ya reintenta errores retryable según `commit.retry.*`; floe fija esas propiedades al crear la tabla (10 reintentos, 100 ms–10 s, tope 120 s; el default de 30 min excede cualquier Lambda). Un `Catalog` envoltorio cuenta intentos y conflictos para las métricas `CommitRetries`/`CommitConflicts`.
- Esto reemplaza, por ahora, al `floe-commit` separado de §4.2: con 2 escritores y lotes de 100 la contención es baja sin agregar otra Lambda ni FIFO.

## 8.7 Decisión: backfill y fuentes existentes (0.2.0)
- **Mismo binario:** `floe backfill` es el CLI y cualquier otra invocación es la Lambda. Así el código de backfill usa el mismo handler, la misma clave de ledger y el mismo parseo que el camino en vivo.
- **Backfill por notificaciones sintéticas:** una notificación de S3 por objeto a una cola propia (`backfill`) con su propio mapeo de eventos capado en 2 Lambdas, para que un backfill no quite escritores a la ingesta en vivo. Reintentos del envío acotados; el ledger hace seguro volver a correr.
- **Rango por carpeta de entrega:** `--from`/`--to` son días UTC de la carpeta `.../CloudTrail/<region>/YYYY/MM/DD/`, no el `eventTime` del archivo. Un objeto de un día puede tener eventos de otro.
- **Listado acotado:** cada carpeta de región se lista una vez, paginada: `start_after` en el día `--from` y corte en la primera clave posterior a `--to` (las claves ordenan por día). Los dos extremos son inclusivos. Primero se cuenta (sin enviar) y después se confirma; el envío informa lo que la cola aceptó y lo que no, contado en el momento del envío.
- **Estimaciones no exactas:** duración y costo salen de una sola corrida con objetos sintéticos chicos (docs/benchmark.md). Se muestran como estimación.
- **Archivados:** GLACIER y DEEP_ARCHIVE no se pueden leer sin restaurar; se cuentan, se informan y no se envían.

## 8.8 Decisión: chequeo de duplicados incremental (0.2.0)

**Problema.** Por defecto, `fast_append` de iceberg-rust lee **todos** los manifests del snapshot actual en cada commit para ver si un archivo ya está. Cada commit agrega un manifest, así que el costo y la duración crecen con cada commit (medido en docs/benchmark.md).

**Qué hace floe.** Desactiva ese chequeo (`with_check_duplicate(false)`) y hace el suyo:

1. Carga la tabla una vez por lote, **antes del primer claim**. Es la *base*, y sirve también para escribir los Parquet.
2. `Claim::New`: no hubo ningún intento antes del claim, y el claim es posterior a la base. Si otro intento commiteó el archivo, lo hizo en un commit posterior a la base. Alcanza con los manifests con número de secuencia mayor que el de la base. Si nadie commiteó, no se lee ninguno.
3. `Claim::Resume`: un intento anterior pudo commitear en cualquier momento. Se leen todos los manifests del snapshot actual, solo en los lotes con algún Resume. El mismo objeto dos veces en un lote no cuenta: el segundo retoma el claim del primero.
4. Cada intento de commit carga la tabla, chequea **esa** versión y commitea contra **esa** versión. `Transaction::commit` recarga la tabla por su cuenta, así que recibe un catálogo que devuelve la versión ya chequeada. El commit exige el UUID de la tabla y el snapshot actual de `main`: si alguien commiteó en el medio, el catálogo lo rechaza y floe carga, chequea y commitea de nuevo, con las propiedades `commit.retry.*`.

**Por qué el rechazo es real.** REST: el servidor valida los requisitos y responde 409. Glue: `iceberg-catalog-glue` recarga la tabla, valida los requisitos contra ella y llama a `UpdateTable` con el `VersionId` que leyó, así que un commit entre la lectura y el update da `ConcurrentModificationException`. REST está probado localmente; Glue, leído en el código y no probado con este cambio.

**Casos:**

| Caso | Qué pasa |
|---|---|
| Dos entregas a la vez, A New y B Resume | La que commitea segunda ve el commit de la primera, antes o después de un rechazo |
| El commit entró pero la respuesta se perdió y el reintento del SDK ve un conflicto | El segundo chequeo encuentra los archivos propios: ya referenciados |
| Error ambiguo (5xx, timeout) | El lote falla, la entrada queda pendiente y la reentrega es un Resume |
| `OPTIMIZE` entre la base y el commit | El chequeo recorre los snapshots desde el actual hasta la base y cuenta también las entradas borradas, así que ve el archivo aunque ya esté reescrito |
| Crash entre commit y `complete`, después uno o más `OPTIMIZE` | El Resume cuenta las entradas borradas del snapshot actual y lee también el snapshot de justo antes de cada reescritura posterior a su primer claim. Un append conserva todas las entradas, así que solo una reescritura puede sacar un archivo del snapshot actual. Cubre el caso mientras `VACUUM` conserve esos snapshots (5 días por defecto) |
| Tabla borrada y recreada durante el lote | El UUID cambió: el lote falla, porque los archivos son de la tabla vieja, y la reentrega escribe en la nueva |
| Tabla en formato v1 | No tiene números de secuencia: siempre el chequeo completo |

**Protección que se pierde.** Un objeto que está en la tabla pero no en el ledger (ingerido por 0.1.0, o ledger perdido) parece nuevo, y su archivo puede estar en un manifest viejo. `full_duplicate_check` (`FLOE_FULL_DUPLICATE_CHECK`, apagado) vuelve a leer todos los manifests en cada commit. Hay que prenderlo mientras se reprocesan esos objetos.

## 8.9 Decisión: reconciliación diaria (0.2.0)

**Problema.** S3 puede no mandar un aviso y no lo reenvía. En la prueba en AWS, un objeto escrito 3 minutos después de crear la notificación nunca generó un mensaje. Sin mensaje no hay error, ni DLQ, ni alarma: solo se ve comparando el bucket con lo procesado.

**Qué hace floe.** Una vez por día, EventBridge Scheduler invoca la misma Lambda con `{"reconcile": {...}}`. Lista las carpetas de entrega de los últimos 2 días y hoy, busca cada objeto en el ledger (`BatchGetItem`) y manda a la cola de ingesta los que no tienen entrada.

- **Sin entrada es la única señal de "nunca avisado".** El claim es lo primero que hace la ingesta. Una entrada pendiente ya se intentó: está en la DLQ, en vuelo o fue sobrescrita. Se cuenta y no se reenvía desde acá: su mensaje sigue en una cola.
- **Los fallidos se reintentan todos los días (0.3).** La corrida mueve la DLQ a la cola de ingesta (`StartMessageMoveTask`). Mover no duplica avisos y le da a cada uno 14 días nuevos; antes vencían y la alarma volvía a OK con el archivo todavía afuera. Se nombra la cola de destino, porque la de origen puede ser la de backfill y no existir más. La alarma mira hacia atrás más de lo que tarda un reintento.
- **Objetos de menos de una hora:** quedan para la próxima corrida. Si la cola viene más atrasada que eso, se manda un aviso repetido y el ledger lo descarta.
- **Sin entrada no siempre es "no está en la tabla"** (ledger perdido, 0.1.0). El aviso lleva `floeCheckTable: true` y el handler busca el nombre determinístico del Parquet en todos los manifests de la base, una vez por lote y antes del primer claim. Si está, completa el ledger sin leer ni escribir nada. Si no está, sigue como un objeto nuevo: cualquier commit posterior a la base lo ve el chequeo de §8.8.
- **Por qué no se lo trata como un Resume:** el Resume reescribe el Parquet en el mismo path antes de chequear. Con un claim nuevo `ingested_at` es otro, así que pisaría con otros bytes un archivo que la tabla ya referencia. Además el objeto se bajaría y parsearía para nada.
- **Las entradas borradas cuentan como presentes:** `OPTIMIZE` movió esas filas a otro archivo. También evita que vuelvan filas borradas a propósito. Si el nombre no aparece en el snapshot actual, se busca también en el snapshot previo a cada reescritura que la tabla conserve (§8.8).
- **Fallar fuerte:** un error de listado, de ledger o de envío, o una ventana que no entra en el timeout, hace fallar la invocación. Como eso no deja mensajes en la DLQ, hay una alarma sobre los errores de la Lambda.
- **Campo desconocido para S3:** un aviso común no lo trae, y cualquier valor distinto de `true` se ignora, así que no puede romper un aviso real.

## 8.10 Decisión: archivos chicos en un Parquet compartido (0.2.0, opcional)

**Problema.** Un Parquet por objeto cuesta un PUT por objeto. Con lotes de 100 objetos chicos, es la parte más grande del costo (5 de 7,8 USD por millón), y los archivos quedan llenos de encabezados.

**Qué hace floe.** Con `merge_objects_below_kb` (`FLOE_MERGE_BELOW_KB`, 0 = apagado), los objetos de un lote de hasta ese tamaño van juntos en un Parquet por día de evento. El tamaño sale del aviso; sin tamaño, el objeto va solo.

**La dificultad.** El chequeo de §8.8 funciona porque el nombre del Parquet sale del objeto: cualquier intento escribe el mismo. Un archivo compartido depende de qué objetos cayeron en el lote, y el reintento llega en otro lote.

**La regla.** Un objeto entra a la tabla por uno de dos caminos, y los dos se conocen antes de commitear:

1. El archivo compartido que anotó su **primer** claim (`merged-<uuid>.parquet`). El nombre lo usa un solo intento, una sola vez.
2. Su archivo propio, el de siempre (`sha256(bucket/key/etag)`). **Todo intento posterior al primero va solo.**

Entonces, contra la misma versión sobre la que commitea (§8.8):

- Un reintento busca su archivo propio y el compartido que figura en el ledger. Si está cualquiera de los dos, el objeto ya entró.
- Un archivo compartido busca el archivo propio de cada uno de sus objetos en los commits posteriores a la base. Si aparece alguno, el compartido no entra, y cada objeto se prepara solo.

No hay escrituras ni lecturas de más en DynamoDB: el ledger guarda la misma `parquet_path`.

**Lo que tiene que valer siempre:** si el archivo compartido está en la tabla, tiene las filas de **todos** los objetos que lo anotaron. Si no, el reintento del que falta lo daría por ingerido y se perdería. Por eso, ante cualquier problema con un objeto (GET, parseo, sobrescrito, error del ledger, memoria) el archivo compartido se abandona y cada uno va solo.

| Caso | Qué pasa |
|---|---|
| Crash antes del commit | Los reintentos van solos. El compartido no está en la tabla |
| Crash entre commit y `complete` | Cada reintento encuentra el compartido, también después de `OPTIMIZE` (§8.8), y completa |
| Otra Lambda ingiere uno de los objetos en el medio | Su commit hace fallar por conflicto al compartido, que en el segundo chequeo ve el archivo propio: los demás van solos |
| Se pierde la respuesta del claim y el SDK lo repite | Vuelve como Resume con la ruta de este mismo intento: sigue en el compartido |
| El claim da error, pero quedó escrito | Se abandona el compartido |
| Se apaga la opción con objetos pendientes | El reintento usa la ruta que está en el ledger, con la opción prendida o no |
| Memoria | Se juntan hasta 1/25 de la memoria disponible en bytes comprimidos. Si descomprimidos no entran, van solos |

**Sin ledger.** El nombre de un archivo compartido no dice qué objetos tiene. Reconcile y `full_duplicate_check` buscan también en `_floe_source_key`, solo en esa columna y en los días cercanos a la entrega. La fila tiene la clave y no el ETag: solo cuenta si se ingirió después de la última escritura del objeto (`HeadObject`), así un contenido nuevo bajo la misma clave no se da por cargado. Con 5 segundos de margen: S3 redondea a segundos y usa otro reloj, y sin margen 4 de 2.000 objetos cargados apenas subidos se repitieron en AWS (23/12/2026).

**Límite.** Una versión de floe sin esta opción no entiende una entrada pendiente que apunta a un archivo compartido: escribiría el objeto solo en esa ruta. Antes de volver atrás hay que apagar la opción y vaciar la cola y la DLQ.

## 8.11 Decisión: GuardDuty como segunda fuente (0.4.0)

- **Una instalación por fuente** (`log_source`, `FLOE_SOURCE`), no dos tablas en la misma Lambda. Cola, ledger, commits, reintentos y alarmas no cambian, y una fuente que falla no frena a la otra. Costo: una segunda instalación.
- **Lo propio de cada fuente está en `Source`** (`floe-cloudtrail`): carpeta en el bucket, extensión, esquema y parser. No hay plugins.
- **`event_time` es `updatedAt`.** Un hallazgo que se repite se exporta otra vez con el mismo `id`; cada versión es una fila. Con `createdAt`, la actualización de un hallazgo viejo caería en una partición vieja, y la búsqueda por día de entrega (8.9) no la encontraría.
- **`resource` y `service` quedan como texto JSON**: su forma cambia con cada tipo de hallazgo. Lo que se copia a columnas da NULL si AWS cambia la forma, y no frena el archivo.
- **Sin carpeta `GuardDuty/` no hay error en la reconciliación:** GuardDuty la crea con el primer hallazgo.

## 9. Roadmap

| Fase | Alcance | Criterio de "listo" |
|---|---|---|
| **0 — Spike** (1–2 semanas) | `floe-cloudtrail` CloudTrail → Parquet local + micro-bench de parsers | Fixtures pasan; primer número de MB/s |
| **1 — MVP** | Lambda única (concurrencia 1) + Glue/S3 Tables + Terraform + e2e local | E2E local verde; 0 pérdidas y 0 duplicados |
| **2 — Robusto** | Split ingest/commit, ledger, DLQ, alarmas, e2e en AWS con todos los escenarios | Suite e2e en AWS verde de forma estable |
| **3 — Benchmark** | Baseline Python, Power Tuning, Firehose, costo real | Resultados publicados y reproducibles |
| **4 — Fuentes** | VPC Flow Logs, ALB y S3 access logs | Cada fuente con fixtures y e2e |
| **5 — Extras** | `floe-compact`, OCSF opcional, `variant` de V3, registro en el Terraform Registry | — |

---

## 10. Riesgos y mitigaciones

| Riesgo | Impacto | Mitigación |
|---|---|---|
| iceberg-rust es pre-1.0 y rompe la API en cada release | Mantenimiento | Fijar la versión exacta; encapsular todo el uso detrás de un trait en `floe-sink`; tests de integración contra el catálogo real |
| Falta de validación de conflictos en iceberg-rust | Datos perdidos o duplicados ante escritores externos | Un solo committer + reintentos + verificación post-commit; seguir el issue upstream y contribuir si hace falta (también suma exposición) |
| Soporte de SigV4 en el cliente REST | Bloquea el uso del endpoint de S3 Tables | Usar el catálogo Glue nativo en v1 |
| Archivos chicos | Consultas lentas y costo de compactación | Batching en SQS + commits en lote + compactación |
| Esquema de CloudTrail cambia | La ingesta se rompe | Columna `_floe_extra` + alarma |
| AWS cubre el caso con CloudWatch unified data management | Menos razones para adoptar floe | Medir el costo real de CloudWatch en el benchmark; posicionar floe como open source, sin lock-in y sobre los logs que ya están en S3 |
| Terminar como Matano (abandonado) | Proyecto muerto | Alcance angosto (solo ingesta, nada de SIEM) y mantenimiento sostenible para una sola persona |
| El ahorro contra Python es chico en $ | Pitch débil | Enfocar el pitch en Security Lake/Firehose y en la calidad de ingeniería, no en "Rust vs Python" |

---

## 11. Próximos pasos concretos
1. Confirmar el nombre (crates.io, GitHub, Terraform Registry).
2. Juntar 20–30 archivos reales de CloudTrail de una cuenta personal y anonimizarlos (account IDs, IPs, ARNs) → fixtures.
3. Spike: `floe-cloudtrail` + criterion con los 4 parsers sobre Graviton.
4. Leer el parseo de CloudTrail de Matano (`lib/rust`). Leer el código de `oxbow` (manejo de eventos y locks) y de `otlp2parquet` (escritura en Iceberg y S3 Tables).
5. ~~Probar `fast_append` de iceberg-rust contra el `iceberg-rest-fixture` en local.~~ **Hecho (17/12/2026):** escritura de Parquet + `fast_append` contra el catálogo REST con RustFS; la tabla la lee pyiceberg de forma independiente (3/3 filas, 1 snapshot). Código en `spikes/fast-append/`.
6. ~~Repetir el spike contra **Glue** y verificar con **Athena**.~~ **Hecho (17/12/2026, us-east-2):** Parquet + `fast_append` vía `iceberg-catalog-glue` 0.11; Athena lee 3/3 filas. Recursos borrados después.
   - **Bloqueante encontrado:** `iceberg-catalog-glue` 0.11 **rechaza `timestamptz`** (`FeatureUnsupported: Conversion from Timestamptz is not supported`, `src/schema.rs`), mientras que la implementación en Java lo mapea a `timestamp` de Glue. El spike usa `timestamp` (UTC implícito) en modo Glue.
   - **Actualización:** se arregló upstream el 16/12/2026 en el PR #3488 (commit `0c6e6b64`), pero todavía no está en ninguna release (la última es la 0.11, del 03/11/2026). Decisión: apuntar `iceberg-catalog-glue` a ese commit de git hasta que salga la 0.12, y usar `timestamptz`.
   - Opciones que se evaluaron antes del arreglo: (a) **arreglarlo upstream**: es un cambio chico (mapear `Timestamptz` → `"timestamp"`, igual que en Java), es la opción recomendada y además da visibilidad; (b) usar `timestamp` sin zona y documentar que está en UTC; (c) usar el catálogo REST de Glue/S3 Tables, que no pasa por esta conversión.
   - Las credenciales SSO no llegan solas a opendal: en local se exportan con `aws configure export-credentials --format env`. En Lambda no hay problema porque el rol ya las pone en variables de entorno.
7. Nombre: el crate `floe` está libre en crates.io. En GitHub ya existen `floeorg/floe` (8 estrellas) y `lapce/floem` (nombre parecido). No bloquea, pero hay que decidir.

---

## Fuentes
- Amazon Security Lake — Pricing: https://aws.amazon.com/security-lake/pricing/
- Amazon Security Lake — Features: https://aws.amazon.com/security-lake/features/
- Amazon Data Firehose — Pricing: https://aws.amazon.com/firehose/pricing/
- AWS Lambda — Pricing: https://aws.amazon.com/lambda/pricing/
- Chariot Solutions — Populating Iceberg Tables with Amazon Data Firehose: https://chariotsolutions.com/blog/post/firehose_iceberg/
- Scanner.dev — Serverless speed: Rust vs Go, Java and Python in AWS Lambda: https://scanner.dev/blog/serverless-speed-rust-vs-go-java-and-python-in-aws-lambda-functions
- Apache Iceberg Rust 0.10.0 release: https://iceberg.apache.org/blog/apache-iceberg-rust-0.10.0-release/
- Apache Iceberg Rust 0.9.0 release: https://iceberg.apache.org/blog/apache-iceberg-rust-0.9.0-release/
- Apache Iceberg Rust 0.8.0 release: https://iceberg.apache.org/blog/apache-iceberg-rust-0.8.0-release/
- iceberg-rust — transaction API: https://rust.iceberg.apache.org/api/src/iceberg/transaction/mod.rs.html
- Amazon S3 Tables — Iceberg REST endpoint: https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-integrating-open-source.html
- Amazon S3 Tables — Glue Iceberg REST endpoint: https://docs.aws.amazon.com/AmazonS3/latest/userguide/s3-tables-integrating-glue-endpoint.html
- Matano: https://github.com/matanolabs/matano
- Amazon CloudWatch unified data management: https://aws.amazon.com/about-aws/whats-new/2025/12/amazon-cloudwatch-unified-management-analytics
- CloudTrail Lake — cambio de disponibilidad: https://docs.aws.amazon.com/awscloudtrail/latest/userguide/cloudtrail-lake-service-availability-change.html
- oxbow (Buoyant Data): https://github.com/buoyant-data/oxbow
- Buoyant Data — Fast, Cheap, and Easy Data Ingestion with AWS Lambda and Delta Lake (DAIS 2024): https://microsites.databricks.com/sites/default/files/dais/2024/D241403B_presentation_1718370919146001H7ad.pdf
- otlp2parquet: https://docs.rs/crate/otlp2parquet/0.2.1
- icepick: https://docs.rs/crate/icepick/0.4.1
- sonic-rs: https://github.com/cloudwego/sonic-rs · benchmark aarch64: https://docs.rs/crate/sonic-rs/0.5.8/source/docs/benchmark_aarch64.md
