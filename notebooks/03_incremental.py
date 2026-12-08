# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Incremental – Lote 2 con MERGE idempotente
# MAGIC
# MAGIC | Problema identificado | Acción a realizar | Resultado esperado |
# MAGIC |---|---|---|
# MAGIC | El lote 2 trae cambios (51) y altas (102) de órdenes | MERGE sobre `silver.ordenes` por `order_id` | Actualiza existentes e inserta nuevas |
# MAGIC | ¿Qué evento prevalece? | Gana el de `updated_at` **más reciente**: `last_updated_at` del evento; en el lote 1 la fecha de la orden | Actualizaciones tardías aplicadas en orden |
# MAGIC | Reejecutar el lote podría duplicar o alterar importes | MERGE con condición `s.updated_at > t.updated_at`; un evento ya aplicado no vuelve a actualizar | 2.ª ejecución: 0 insertadas, 0 actualizadas |
# MAGIC | Columnas nuevas (`last_updated_at`, `promotion_code`, `unknown_field`) | Se registran en `silver.cambios_esquema`; las conocidas se mapean y las desconocidas se conservan en Bronze/cuarentena | Cambio de esquema controlado, sin pérdida silenciosa |
# MAGIC | Registros sin campos obligatorios (`quantity = "dos"`, sin precio, `unknown_field`) | `ESQUEMA_INCOMPLETO` + mismas reglas de Silver | A cuarentena con motivo |
# MAGIC | Varios eventos de la misma orden en el lote | Se aplica solo el más reciente; los otros → `EVENTO_SUPERADO` | Un evento por orden |

# COMMAND ----------

dbutils.widgets.text("batch_id", "LOTE_02")
BATCH_ID = dbutils.widgets.get("batch_id").strip()

BRONZE = "workspace.bronze"
SILVER = "workspace.silver"
FUENTE = "ordenes_incremental"
TRAZA = ["batch_id", "source_file", "ingest_ts"]
ESTADOS_ORDEN = ["DELIVERED", "PENDING", "CANCELLED"]
OBLIGATORIAS = ["order_id", "customer_id", "product_id", "order_date", "quantity",
                "unit_price", "currency", "status", "last_updated_at"]
MAPEADAS = OBLIGATORIAS + ["channel", "source_system", "promotion_code"]

from pyspark.sql import functions as F, Window as W

spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER}.cambios_esquema (
  batch_id STRING, columna STRING, tratamiento STRING, filas_con_valor BIGINT, processed_ts TIMESTAMP) USING DELTA""")
spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER}.estado_incremental (
  batch_id STRING, ejecucion INT, ordenes_antes BIGINT, monto_antes DECIMAL(18,2),
  insertadas BIGINT, actualizadas BIGINT, ordenes_despues BIGINT, monto_despues DECIMAL(18,2),
  processed_ts TIMESTAMP) USING DELTA""")

# COMMAND ----------

raw = spark.table(f"{BRONZE}.ordenes_cambios_raw").filter(F.col("batch_id") == BATCH_ID)
n_origen = raw.count()
cols_datos = [c for c in raw.columns if c not in TRAZA]
print("Filas del lote:", n_origen)
print("Columnas recibidas:", cols_datos)

def col(c):
    """Columna si existe en el lote; null si no llegó (esquema variable)."""
    return F.col(c) if c in raw.columns else F.lit(None).cast("string")

# COMMAND ----------

# MAGIC %md ## Control del cambio de esquema

# COMMAND ----------

cols_lote1 = set(spark.table(f"{BRONZE}.ordenes_raw").columns)
registro = []
for c in cols_datos:
    if c in cols_lote1:
        continue
    tratamiento = ("MAPEADA_A_SILVER" if c in MAPEADAS
                   else "NO_MAPEADA: se conserva en Bronze y en cuarentena")
    registro.append((BATCH_ID, c, tratamiento, raw.filter(F.col(c).isNotNull()).count()))

spark.sql(f"DELETE FROM {SILVER}.cambios_esquema WHERE batch_id = :b", args={"b": BATCH_ID})
(spark.createDataFrame(registro, "batch_id string, columna string, tratamiento string, filas_con_valor long")
 .withColumn("processed_ts", F.current_timestamp())
 .write.mode("append").saveAsTable(f"{SILVER}.cambios_esquema"))
display(spark.table(f"{SILVER}.cambios_esquema").filter(F.col("batch_id") == BATCH_ID))

# COMMAND ----------

# MAGIC %md ## Normalización y validación (mismas reglas que Silver)

# COMMAND ----------

ids_clientes = spark.table(f"{SILVER}.clientes").select("customer_id").withColumn("_cli_ok", F.lit(True))
ids_productos = spark.table(f"{SILVER}.productos").select("product_id").withColumn("_prod_ok", F.lit(True))

def fecha(c, formatos):
    return F.to_date(F.coalesce(*[F.expr(f"try_to_timestamp(trim({c}), '{f}')") for f in formatos]))

df = (raw
      .withColumn("_registro", F.to_json(F.struct(*cols_datos)))
      .withColumn("_hash", F.sha2("_registro", 256))
      .withColumn("order_id", F.trim(col("order_id")))
      .withColumn("customer_id", F.trim(col("customer_id")))
      .withColumn("product_id", F.trim(col("product_id")))
      .withColumn("order_date_n", fecha("order_date", ["yyyy-MM-dd", "dd/MM/yyyy"]))
      .withColumn("quantity_n", F.expr("try_cast(trim(quantity) AS INT)"))
      .withColumn("unit_price_n", F.expr("try_cast(replace(trim(unit_price), ',', '.') AS DECIMAL(12,2))"))
      .withColumn("currency_n", F.upper(F.trim(col("currency"))))
      .withColumn("status_n", F.upper(F.trim(col("status"))))
      .withColumn("channel_n", F.upper(F.trim(col("channel"))))
      .withColumn("updated_at", F.expr("try_cast(last_updated_at AS TIMESTAMP)"))
      .withColumn("_faltantes", F.size(F.filter(F.array(*[F.when(col(c).isNull(), F.lit(c)) for c in OBLIGATORIAS]),
                                                 lambda x: x.isNotNull())))
      .join(ids_clientes, "customer_id", "left")
      .join(ids_productos, "product_id", "left"))

# 1) Duplicados exactos  2) varios eventos de la misma orden: gana el más reciente
w_hash = W.partitionBy("_hash").orderBy("ingest_ts")
w_orden = W.partitionBy("order_id").orderBy(F.col("updated_at").desc_nulls_last(), "_hash")
df = (df.withColumn("_rn_hash", F.row_number().over(w_hash))
        .withColumn("_rn_orden", F.row_number().over(w_orden)))

REGLAS = [
    ("ESQUEMA_INCOMPLETO", F.col("_faltantes") > 0),
    ("FECHA_ACTUALIZACION_INVALIDA", F.col("updated_at").isNull()),
    ("FECHA_INVALIDA", F.col("order_date_n").isNull()),
    ("PRECIO_INVALIDO", F.col("unit_price_n").isNull() | (F.col("unit_price_n") <= 0)),
    ("CANTIDAD_INVALIDA", F.col("quantity_n").isNull() | (F.col("quantity_n") <= 0)),
    ("MONEDA_NO_SOPORTADA", F.coalesce(F.col("currency_n") != "USD", F.lit(True))),
    ("ESTADO_INVALIDO", ~F.coalesce(F.col("status_n").isin(ESTADOS_ORDEN), F.lit(False))),
    ("CLIENTE_HUERFANO", F.col("_cli_ok").isNull()),
    ("PRODUCTO_HUERFANO", F.col("_prod_ok").isNull()),
]
razon = None
for codigo, cond in REGLAS:
    razon = F.when(cond, F.lit(codigo)) if razon is None else razon.when(cond, F.lit(codigo))

df = df.withColumn(
    "categoria",
    F.when(F.col("_rn_hash") > 1, "DUPLICADO")
     .when(F.col("_rn_orden") > 1, "DUPLICADO")
     .when(razon.isNotNull(), "RECHAZADO")
     .otherwise("ACEPTADO")
).withColumn(
    "reason_code",
    F.when(F.col("_rn_hash") > 1, "DUPLICADO_EXACTO")
     .when(F.col("_rn_orden") > 1, "EVENTO_SUPERADO")
     .otherwise(razon)
)

aceptados = df.filter("categoria = 'ACEPTADO'")
descartes = df.filter("categoria <> 'ACEPTADO'")

# COMMAND ----------

# MAGIC %md ## Cuarentena y conciliación del lote

# COMMAND ----------

spark.sql(f"DELETE FROM {SILVER}.cuarentena WHERE fuente = :f AND batch_id = :b", args={"f": FUENTE, "b": BATCH_ID})
(descartes.select(F.lit(FUENTE).alias("fuente"), *TRAZA, F.col("order_id").alias("record_key"),
                  "categoria", "reason_code", F.col("_registro").alias("registro_original"))
 .withColumn("processed_ts", F.current_timestamp())
 .write.mode("append").saveAsTable(f"{SILVER}.cuarentena"))

n_ok = aceptados.count()
n_rech = df.filter("categoria = 'RECHAZADO'").count()
n_dup = df.filter("categoria = 'DUPLICADO'").count()
spark.sql(f"DELETE FROM {SILVER}.conciliacion WHERE fuente = :f AND batch_id = :b", args={"f": FUENTE, "b": BATCH_ID})
(spark.createDataFrame([(FUENTE, BATCH_ID, n_origen, n_ok, n_rech, n_dup, n_origen == n_ok + n_rech + n_dup)],
                       "fuente string, batch_id string, n_origen long, n_aceptados long, "
                       "n_rechazados long, n_duplicados long, cuadra boolean")
 .withColumn("processed_ts", F.current_timestamp())
 .write.mode("append").saveAsTable(f"{SILVER}.conciliacion"))
print(f"origen={n_origen} aceptados={n_ok} rechazados={n_rech} duplicados={n_dup} cuadra={n_origen == n_ok + n_rech + n_dup}")

# COMMAND ----------

# MAGIC %md ## MERGE en silver.ordenes (precedencia por updated_at)

# COMMAND ----------

def estado():
    r = spark.sql(f"SELECT COUNT(*) n, CAST(SUM(amount) AS DECIMAL(18,2)) m FROM {SILVER}.ordenes").first()
    return r["n"], r["m"]

n_antes, m_antes = estado()

(aceptados.select(
    "order_id", "customer_id", "product_id",
    F.col("order_date_n").alias("order_date"),
    F.col("quantity_n").alias("quantity"),
    F.col("unit_price_n").alias("unit_price"),
    (F.col("quantity_n") * F.col("unit_price_n")).cast("decimal(14,2)").alias("amount"),
    F.col("currency_n").alias("currency"),
    F.col("status_n").alias("status"),
    F.col("channel_n").alias("channel"),
    col("source_system").alias("source_system"),
    col("promotion_code").alias("promotion_code"),
    "updated_at", *TRAZA)
 .withColumn("silver_ts", F.current_timestamp())
 .createOrReplaceTempView("_cambios"))

resultado = spark.sql(f"""
MERGE INTO {SILVER}.ordenes t
USING _cambios s
ON t.order_id = s.order_id
WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *
""").first().asDict()
print(resultado)

n_despues, m_despues = estado()
insertadas = int(resultado.get("num_inserted_rows", 0))
actualizadas = int(resultado.get("num_updated_rows", 0))
ejecucion = spark.table(f"{SILVER}.estado_incremental").filter(F.col("batch_id") == BATCH_ID).count() + 1

(spark.createDataFrame([(BATCH_ID, ejecucion, n_antes, m_antes, insertadas, actualizadas, n_despues, m_despues)],
                       "batch_id string, ejecucion int, ordenes_antes long, monto_antes decimal(18,2), "
                       "insertadas long, actualizadas long, ordenes_despues long, monto_despues decimal(18,2)")
 .withColumn("processed_ts", F.current_timestamp())
 .write.mode("append").saveAsTable(f"{SILVER}.estado_incremental"))

# COMMAND ----------

# MAGIC %md ## Evidencia: estado antes/después por ejecución (la 2.ª debe mostrar 0 cambios)

# COMMAND ----------

display(spark.table(f"{SILVER}.estado_incremental").orderBy("processed_ts"))

# COMMAND ----------

display(spark.sql(f"""
SELECT categoria, reason_code, COUNT(*) AS registros
FROM {SILVER}.cuarentena WHERE fuente = '{FUENTE}' AND batch_id = '{BATCH_ID}'
GROUP BY categoria, reason_code ORDER BY registros DESC"""))

# COMMAND ----------

# Ejemplo de actualización tardía: una orden del lote 1 modificada en el lote 2
display(spark.sql(f"""
SELECT order_id, status, quantity, amount, promotion_code, updated_at, batch_id
FROM {SILVER}.ordenes WHERE order_id = 'O000200'"""))
