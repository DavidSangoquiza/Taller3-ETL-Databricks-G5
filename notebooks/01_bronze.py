# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Bronze – Ingesta de fuentes (Retail Andino 360)
# MAGIC
# MAGIC | Problema identificado | Acción a realizar | Resultado esperado |
# MAGIC |---|---|---|
# MAGIC | Las fuentes llegan en CSV (`,` y `;`), JSONL anidado y Parquet | Un lector por formato, sin limpiar datos | Todas las fuentes cargadas en Delta |
# MAGIC | Si se infieren tipos, valores como `sin_precio`, `fecha_desconocida` o `"dos"` se vuelven null | CSV y JSON se leen como texto (`inferSchema=False`, `primitivesAsString=True`) | Se conserva el valor original para auditar |
# MAGIC | Los CSV traen BOM UTF-8 y la 1.ª columna puede leerse como `﻿order_id` | Se limpia solo el **nombre** de la columna | Columnas con nombres correctos |
# MAGIC | Hay que saber de dónde y cuándo vino cada fila | Se agregan `source_file`, `batch_id`, `ingest_ts` | Trazabilidad fila a fila |
# MAGIC | Una reejecución no debe duplicar ni sobrescribir el histórico | Escritura `append` + tabla `control_cargas`; si el lote ya se cargó, se omite | Bronze sin duplicados por reejecución |

# COMMAND ----------

dbutils.widgets.text("batch_id", "LOTE_01")
BATCH_ID = dbutils.widgets.get("batch_id").strip()

CATALOGO = "workspace"
BRONZE = "bronze"
VOLUME = "taller_retail"
BASE = f"/Volumes/{CATALOGO}/{BRONZE}/{VOLUME}"
CONTROL = f"{CATALOGO}.{BRONZE}.control_cargas"

print("Lote:", BATCH_ID, "| Ruta base:", BASE)

# COMMAND ----------

from pyspark.sql import functions as F

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {CONTROL} (
  batch_id       STRING,
  tabla_destino  STRING,
  archivo        STRING,
  formato        STRING,
  filas_leidas   BIGINT,
  filas_escritas BIGINT,
  estado         STRING,
  mensaje        STRING,
  ingest_ts      TIMESTAMP
) USING DELTA
""")

# COMMAND ----------

# Fuentes por lote: tabla destino, formato, ruta relativa, separador, permitir cambio de esquema
FUENTES = {
    "LOTE_01": [
        ("ordenes_raw",            "csv",     "entrada_csv/ordenes_lote_01.csv",                 ",", False),
        ("facturas_proveedor_raw", "csv",     "entrada_csv/facturas_proveedor_puntoycoma.csv",   ";", False),
        ("devoluciones_raw",       "csv",     "entrada_csv/devoluciones.csv",                    ",", False),
        ("clientes_raw",           "jsonl",   "entrada_json/clientes.jsonl",                     None, False),
        ("pagos_raw",              "jsonl",   "entrada_json/pagos.jsonl",                        None, False),
        ("productos_raw",          "parquet", "entrada_parquet/productos.parquet",               None, False),
        ("inventario_raw",         "parquet", "entrada_parquet/inventario.parquet",              None, False),
    ],
    # Lote incremental (Fase D). mergeSchema=True para registrar columnas nuevas sin perderlas.
    "LOTE_02": [
        ("ordenes_cambios_raw",    "jsonl",   "incremental/ordenes_cambios_lote_02.jsonl",       None, True),
    ],
}

# COMMAND ----------

def limpiar_nombres(df):
    """Quita el BOM y espacios solo de los NOMBRES de columna (los valores no se tocan)."""
    return df.toDF(*[c.replace("﻿", "").strip() for c in df.columns])


def leer(formato, ruta, sep):
    if formato == "csv":
        df = (spark.read
              .option("header", True)
              .option("inferSchema", False)   # todo como texto
              .option("sep", sep)
              .option("encoding", "UTF-8")
              .csv(ruta))
        df = limpiar_nombres(df)
    elif formato == "jsonl":
        df = (spark.read
              .option("primitivesAsString", True)  # conserva "dos", "25.87", etc.
              .json(ruta))
    elif formato == "parquet":
        df = spark.read.parquet(ruta)
    else:
        raise ValueError(f"Formato no soportado: {formato}")
    return df.select("*", F.col("_metadata.file_path").alias("source_file"))


def ya_cargado(destino):
    return spark.sql(
        f"SELECT 1 FROM {CONTROL} WHERE batch_id = :b AND tabla_destino = :t AND estado = 'OK'",
        args={"b": BATCH_ID, "t": destino},
    ).count() > 0


def registrar(destino, archivo, formato, leidas, escritas, estado, mensaje):
    (spark.createDataFrame(
        [(BATCH_ID, destino, archivo, formato, leidas, escritas, estado, mensaje)],
        "batch_id string, tabla_destino string, archivo string, formato string, "
        "filas_leidas long, filas_escritas long, estado string, mensaje string")
     .withColumn("ingest_ts", F.current_timestamp())
     .write.mode("append").saveAsTable(CONTROL))


def ingerir(tabla, formato, ruta_rel, sep, merge_schema):
    destino = f"{CATALOGO}.{BRONZE}.{tabla}"
    if ya_cargado(destino):
        print(f"OMITIDO  {destino}: el lote {BATCH_ID} ya estaba cargado")
        registrar(destino, ruta_rel, formato, 0, 0, "OMITIDO", "Lote ya cargado; no se duplica")
        return
    try:
        df = (leer(formato, f"{BASE}/{ruta_rel}", sep)
              .withColumn("batch_id", F.lit(BATCH_ID))
              .withColumn("ingest_ts", F.current_timestamp()))
        leidas = df.count()
        writer = df.write.format("delta").mode("append")
        if merge_schema:
            writer = writer.option("mergeSchema", "true")
        writer.saveAsTable(destino)
        escritas = spark.table(destino).filter(F.col("batch_id") == BATCH_ID).count()
        estado = "OK" if leidas == escritas else "DESCUADRE"
        registrar(destino, ruta_rel, formato, leidas, escritas, estado, None)
        print(f"{estado:8} {destino}: leídas={leidas} escritas={escritas}")
    except Exception as e:
        registrar(destino, ruta_rel, formato, None, None, "ERROR", str(e)[:500])
        raise

# COMMAND ----------

# MAGIC %md ## Ejecución del lote

# COMMAND ----------

if BATCH_ID not in FUENTES:
    raise ValueError(f"batch_id desconocido: {BATCH_ID}. Valores válidos: {list(FUENTES)}")

for fuente in FUENTES[BATCH_ID]:
    ingerir(*fuente)

# COMMAND ----------

# MAGIC %md ## Evidencia: conteos por archivo y lote

# COMMAND ----------

ESPERADO = {
    "ordenes_raw": 5006, "facturas_proveedor_raw": 300, "devoluciones_raw": 220,
    "clientes_raw": 502, "pagos_raw": 4600, "productos_raw": 80, "inventario_raw": 240,
    "ordenes_cambios_raw": 153,
}
esperado_df = spark.createDataFrame(
    [(f"{CATALOGO}.{BRONZE}.{k}", v) for k, v in ESPERADO.items()],
    "tabla_destino string, filas_esperadas long")

display(
    spark.table(CONTROL)
    .join(esperado_df, "tabla_destino", "left")
    .withColumn("cuadra", F.col("filas_escritas") == F.col("filas_esperadas"))
    .select("batch_id", "tabla_destino", "archivo", "formato", "filas_leidas",
            "filas_escritas", "filas_esperadas", "cuadra", "estado", "mensaje", "ingest_ts")
    .orderBy("ingest_ts")
)

# COMMAND ----------

# MAGIC %md ## Verificaciones rápidas

# COMMAND ----------

# 1) El BOM ya no está en el nombre de la primera columna
print(spark.table(f"{CATALOGO}.{BRONZE}.ordenes_raw").columns)

# 2) Los valores originales se conservan (no se convirtieron en null)
display(spark.sql(f"""
SELECT 'order_date' AS campo, order_date AS valor, COUNT(*) AS filas
FROM {CATALOGO}.{BRONZE}.ordenes_raw WHERE order_date = 'fecha_desconocida' GROUP BY order_date
UNION ALL
SELECT 'unit_price', unit_price, COUNT(*)
FROM {CATALOGO}.{BRONZE}.ordenes_raw WHERE unit_price = 'sin_precio' GROUP BY unit_price
"""))

# 3) Estructura anidada conservada en JSON
spark.table(f"{CATALOGO}.{BRONZE}.pagos_raw").printSchema()
