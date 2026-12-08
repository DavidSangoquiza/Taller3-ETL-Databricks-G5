# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Silver – Normalización, validación y cuarentena
# MAGIC
# MAGIC Categorías **excluyentes** por registro de origen: `ACEPTADO`, `RECHAZADO` (con `reason_code`) o `DUPLICADO` (copia exacta descartada).
# MAGIC Nada se elimina en silencio: rechazados y duplicados quedan en `silver.cuarentena` con el registro original.
# MAGIC
# MAGIC | Problema identificado | Acción a realizar | Resultado esperado |
# MAGIC |---|---|---|
# MAGIC | Fechas `yyyy-MM-dd`, `dd/MM/yyyy` y `fecha_desconocida` | Probar ambos formatos con `try_to_timestamp`; si ninguno aplica → `FECHA_INVALIDA` | Fecha única tipo DATE |
# MAGIC | Precios con coma decimal y `sin_precio` | Reemplazar `,` por `.` y `try_cast` a DECIMAL(12,2); nulo o ≤ 0 → `PRECIO_INVALIDO` | Precio numérico |
# MAGIC | Cantidades 0 o negativas en órdenes | Una cantidad ≤ 0 no es una venta (las devoluciones vienen en su propio archivo) → `CANTIDAD_INVALIDA` | Solo cantidades positivas |
# MAGIC | Status `DELIVERED`, `delivered`, `" delivered "` | `upper(trim())` y validar contra DELIVERED / PENDING / CANCELLED | Dominio cerrado |
# MAGIC | Clientes y productos inexistentes | Validar contra clientes y productos aceptados → `CLIENTE_HUERFANO` / `PRODUCTO_HUERFANO` | Integridad referencial |
# MAGIC | Filas duplicadas exactas | Hash de las columnas de negocio; se conserva la primera → `DUPLICADO` | Sin duplicados físicos |
# MAGIC | Pagos con importe nulo o de órdenes inexistentes | `IMPORTE_INVALIDO` / `ORDEN_INEXISTENTE`. Los DECLINED son válidos (se usan para la tasa de rechazo) | Pagos confiables |
# MAGIC | Devoluciones huérfanas o mayores a lo pedido | `ORDEN_INEXISTENTE` / `CANTIDAD_EXCEDE_PEDIDO` (acumulado por orden) | Devoluciones descontables |
# MAGIC | Stock negativo | `STOCK_NEGATIVO` | Inventario físicamente posible |
# MAGIC | Facturas de proveedor con `;` y coma decimal | Convertir importe y fecha; se guardan aparte, **no son ventas** | Tabla independiente |

# COMMAND ----------

dbutils.widgets.text("batch_id", "LOTE_01")
BATCH_ID = dbutils.widgets.get("batch_id").strip()

BRONZE = "workspace.bronze"
SILVER = "workspace.silver"
ESTADOS_ORDEN = ["DELIVERED", "PENDING", "CANCELLED"]
ESTADOS_PAGO = ["APPROVED", "DECLINED"]

from pyspark.sql import functions as F, Window as W

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER}.cuarentena (
  fuente STRING, batch_id STRING, source_file STRING, ingest_ts TIMESTAMP,
  record_key STRING, categoria STRING, reason_code STRING,
  registro_original STRING, processed_ts TIMESTAMP
) USING DELTA""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {SILVER}.conciliacion (
  fuente STRING, batch_id STRING, n_origen BIGINT, n_aceptados BIGINT,
  n_rechazados BIGINT, n_duplicados BIGINT, cuadra BOOLEAN, processed_ts TIMESTAMP
) USING DELTA""")

# COMMAND ----------

# MAGIC %md ## Funciones comunes

# COMMAND ----------

TRAZA = ["batch_id", "source_file", "ingest_ts"]

def bronze(tabla):
    return spark.table(f"{BRONZE}.{tabla}").filter(F.col("batch_id") == BATCH_ID)


def fecha(col, formatos):
    """Prueba varios formatos; devuelve null si ninguno aplica (no lanza error)."""
    intentos = [F.expr(f"try_to_timestamp(trim({col}), '{f}')") for f in formatos]
    return F.to_date(F.coalesce(*intentos))


def decimal(col):
    return F.expr(f"try_cast(replace(trim(cast({col} AS STRING)), ',', '.') AS DECIMAL(12,2))")


def entero(col):
    return F.expr(f"try_cast(trim(cast({col} AS STRING)) AS INT)")


def clasificar(df, cols_originales, key, reglas):
    """Separa un DataFrame en aceptados, rechazados y duplicados exactos.
    reglas: lista ordenada [(reason_code, condición)]; se asigna la primera que se cumple."""
    df = df.withColumn("_registro", F.to_json(F.struct(*cols_originales)))
    df = df.withColumn("_hash", F.sha2("_registro", 256))
    w = W.partitionBy("_hash").orderBy("ingest_ts", "source_file")
    df = df.withColumn("_rn", F.row_number().over(w))
    duplicados = df.filter("_rn > 1")
    unicos = df.filter("_rn = 1")
    # Misma llave con contenido distinto: conflicto que no se resuelve en este lote
    unicos = unicos.withColumn("_n_key", F.count("*").over(W.partitionBy(key)))
    reglas = [("ID_DUPLICADO_CONFLICTO", F.col("_n_key") > 1)] + reglas
    razon = None
    for codigo, cond in reglas:
        razon = F.when(cond, F.lit(codigo)) if razon is None else razon.when(cond, F.lit(codigo))
    unicos = unicos.withColumn("reason_code", razon)
    aceptados = unicos.filter("reason_code IS NULL")
    rechazados = unicos.filter("reason_code IS NOT NULL")
    return aceptados, rechazados, duplicados


def a_cuarentena(fuente, key, rechazados, duplicados):
    cols = ["fuente", "batch_id", "source_file", "ingest_ts", "record_key",
            "categoria", "reason_code", "registro_original", "processed_ts"]
    r = (rechazados.select(F.lit(fuente).alias("fuente"), *TRAZA, F.col(key).cast("string").alias("record_key"),
                           F.lit("RECHAZADO").alias("categoria"), "reason_code",
                           F.col("_registro").alias("registro_original"))
         .withColumn("processed_ts", F.current_timestamp()))
    d = (duplicados.select(F.lit(fuente).alias("fuente"), *TRAZA, F.col(key).cast("string").alias("record_key"),
                           F.lit("DUPLICADO").alias("categoria"), F.lit("DUPLICADO_EXACTO").alias("reason_code"),
                           F.col("_registro").alias("registro_original"))
         .withColumn("processed_ts", F.current_timestamp()))
    # Idempotente: se reemplazan solo las filas de esta fuente y este lote
    spark.sql(f"DELETE FROM {SILVER}.cuarentena WHERE fuente = :f AND batch_id = :b",
              args={"f": fuente, "b": BATCH_ID})
    r.select(cols).unionByName(d.select(cols)).write.mode("append").saveAsTable(f"{SILVER}.cuarentena")


def upsert(df, tabla, keys, condicion_update=None):
    """MERGE idempotente. condicion_update define la precedencia (p. ej. el cambio más reciente gana)."""
    destino = f"{SILVER}.{tabla}"
    df = df.withColumn("silver_ts", F.current_timestamp())
    if not spark.catalog.tableExists(destino):
        df.write.format("delta").saveAsTable(destino)
        return
    df.createOrReplaceTempView("_src")
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    cond = f" AND ({condicion_update})" if condicion_update else ""
    spark.sql(f"""
        MERGE WITH SCHEMA EVOLUTION INTO {destino} t USING _src s ON {on}
        WHEN MATCHED{cond} THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")


resumen = []

def conciliar(fuente, n_origen, aceptados, rechazados, duplicados):
    a, r, d = aceptados.count(), rechazados.count(), duplicados.count()
    resumen.append((fuente, BATCH_ID, n_origen, a, r, d, n_origen == a + r + d))
    print(f"{fuente:20} origen={n_origen:5} aceptados={a:5} rechazados={r:4} duplicados={d:3} cuadra={n_origen == a + r + d}")


def procesar(fuente, tabla_bronze, key, preparar, reglas, columnas_silver, tabla_silver, condicion_update=None):
    raw = bronze(tabla_bronze)
    originales = [c for c in raw.columns if c not in TRAZA]
    df = preparar(raw)
    ok, rech, dup = clasificar(df, originales, key, reglas)
    a_cuarentena(fuente, key, rech, dup)
    upsert(ok.select(*columnas_silver, *TRAZA), tabla_silver, [key] if isinstance(key, str) else key, condicion_update)
    conciliar(fuente, raw.count(), ok, rech, dup)
    return ok

# COMMAND ----------

# MAGIC %md ## Productos e inventario

# COMMAND ----------

productos = procesar(
    "productos", "productos_raw", "product_id",
    lambda df: (df.withColumn("product_id", F.trim("product_id"))
                  .withColumn("unit_price_usd", decimal("unit_price_usd"))
                  .withColumn("cost_usd", decimal("cost_usd"))
                  .withColumn("category", F.initcap(F.trim("category")))
                  .withColumn("margen_negativo", F.col("cost_usd") > F.col("unit_price_usd"))),
    [("PRECIO_INVALIDO", F.col("unit_price_usd").isNull() | (F.col("unit_price_usd") <= 0))],
    ["product_id", "product_name", "category", "unit_price_usd", "cost_usd", "active", "margen_negativo"],
    "productos")
ids_productos = productos.select("product_id").distinct()

# COMMAND ----------

inventario = procesar(
    "inventario", "inventario_raw", "_inv_key",
    lambda df: (df.withColumn("stock_qty", entero("stock_qty"))
                  .withColumn("reserved_qty", entero("reserved_qty"))
                  .withColumn("snapshot_date", F.to_date(F.col("snapshot_date").cast("string")))
                  .withColumn("_inv_key", F.concat_ws("|", "product_id", "warehouse_id", "snapshot_date"))
                  .join(ids_productos.withColumn("_prod_ok", F.lit(True)), "product_id", "left")),
    [("STOCK_NEGATIVO", F.col("stock_qty") < 0),
     ("PRODUCTO_HUERFANO", F.col("_prod_ok").isNull())],
    ["_inv_key", "product_id", "warehouse_id", "snapshot_date", "stock_qty", "reserved_qty",
     (F.col("stock_qty") - F.col("reserved_qty")).alias("disponible"),
     (F.col("reserved_qty") > F.col("stock_qty")).alias("reservado_mayor_stock")],
    "inventario")

# COMMAND ----------

# MAGIC %md ## Clientes

# COMMAND ----------

clientes = procesar(
    "clientes", "clientes_raw", "customer_id",
    lambda df: (df.withColumn("customer_id", F.trim("customer_id"))
                  .withColumn("email", F.lower(F.trim("contact.email")))
                  .withColumn("phone", F.trim("contact.phone"))
                  .withColumn("city", F.initcap(F.trim("address.city")))
                  .withColumn("country", F.upper(F.trim("address.country")))
                  .withColumn("signup_date", fecha("signup_at", ["yyyy-MM-dd"]))
                  .withColumn("segment", F.trim("segment"))
                  .withColumn("email_valido", F.coalesce(F.col("email").rlike("^[^@ ]+@[^@ ]+$"), F.lit(False)))),
    [("CLIENTE_ID_NULO", F.col("customer_id").isNull())],
    ["customer_id", "name", "email", "phone", "city", "country", "signup_date", "segment", "email_valido"],
    "clientes")
ids_clientes = clientes.select("customer_id").distinct()

# COMMAND ----------

# MAGIC %md ## Órdenes
# MAGIC Precedencia: `updated_at` = `last_updated_at` del evento o, si no existe (lote 1), la fecha de la orden. En el MERGE solo actualiza un registro igual o más reciente.

# COMMAND ----------

def preparar_ordenes(df):
    return (df.withColumn("order_id", F.trim("order_id"))
              .withColumn("customer_id", F.trim("customer_id"))
              .withColumn("product_id", F.trim("product_id"))
              .withColumn("order_date_n", fecha("order_date", ["yyyy-MM-dd", "dd/MM/yyyy"]))
              .withColumn("quantity_n", entero("quantity"))
              .withColumn("unit_price_n", decimal("unit_price"))
              .withColumn("currency_n", F.upper(F.trim("currency")))
              .withColumn("status_n", F.upper(F.trim("status")))
              .withColumn("channel_n", F.upper(F.trim("channel")))
              .join(ids_clientes.withColumn("_cli_ok", F.lit(True)), "customer_id", "left")
              .join(ids_productos.withColumn("_prod_ok", F.lit(True)), "product_id", "left"))

REGLAS_ORDENES = [
    ("FECHA_INVALIDA", F.col("order_date_n").isNull()),
    ("PRECIO_INVALIDO", F.col("unit_price_n").isNull() | (F.col("unit_price_n") <= 0)),
    ("CANTIDAD_INVALIDA", F.col("quantity_n").isNull() | (F.col("quantity_n") <= 0)),
    ("MONEDA_NO_SOPORTADA", F.coalesce(F.col("currency_n") != "USD", F.lit(True))),
    ("ESTADO_INVALIDO", ~F.coalesce(F.col("status_n").isin(ESTADOS_ORDEN), F.lit(False))),
    ("CLIENTE_HUERFANO", F.col("_cli_ok").isNull()),
    ("PRODUCTO_HUERFANO", F.col("_prod_ok").isNull()),
]

COLS_ORDENES = [
    "order_id", "customer_id", "product_id",
    F.col("order_date_n").alias("order_date"),
    F.col("quantity_n").alias("quantity"),
    F.col("unit_price_n").alias("unit_price"),
    (F.col("quantity_n") * F.col("unit_price_n")).cast("decimal(14,2)").alias("amount"),
    F.col("currency_n").alias("currency"),
    F.col("status_n").alias("status"),
    F.col("channel_n").alias("channel"),
    "source_system",
    F.lit(None).cast("string").alias("promotion_code"),
    F.col("order_date_n").cast("timestamp").alias("updated_at"),
]

ordenes = procesar("ordenes", "ordenes_raw", "order_id", preparar_ordenes, REGLAS_ORDENES,
                   COLS_ORDENES, "ordenes", condicion_update="s.updated_at >= t.updated_at")

# COMMAND ----------

# MAGIC %md ## Pagos y devoluciones
# MAGIC `ORDEN_INEXISTENTE` = la orden no existe en ninguna fuente. Si la orden existe pero está en cuarentena, el registro se acepta con `orden_aceptada = false` y Gold lo excluye.

# COMMAND ----------

ids_ordenes_origen = spark.table(f"{BRONZE}.ordenes_raw").select(F.trim("order_id").alias("order_id"))
if spark.catalog.tableExists(f"{BRONZE}.ordenes_cambios_raw"):
    ids_ordenes_origen = ids_ordenes_origen.unionByName(
        spark.table(f"{BRONZE}.ordenes_cambios_raw").select(F.trim("order_id").alias("order_id")))
ids_ordenes_origen = ids_ordenes_origen.distinct().withColumn("_orden_existe", F.lit(True))
ordenes_ok = spark.table(f"{SILVER}.ordenes").select("order_id", F.col("quantity").alias("_qty_pedida"),
                                                     F.col("order_date").alias("_fecha_pedido"),
                                                     F.lit(True).alias("orden_aceptada"))

pagos = procesar(
    "pagos", "pagos_raw", "payment_id",
    lambda df: (df.withColumn("order_id", F.trim("order_id"))
                  .withColumn("event_ts", F.expr("try_cast(event_time AS TIMESTAMP)"))
                  .withColumn("amount", decimal("payment.amount"))
                  .withColumn("currency", F.upper(F.trim("payment.currency")))
                  .withColumn("method", F.lower(F.trim("payment.method")))
                  .withColumn("provider", F.trim("gateway.provider"))
                  .withColumn("response", F.upper(F.trim("gateway.response")))
                  .join(ids_ordenes_origen, "order_id", "left")
                  .join(ordenes_ok.select("order_id", "orden_aceptada"), "order_id", "left")
                  .withColumn("orden_aceptada", F.coalesce("orden_aceptada", F.lit(False)))),
    [("FECHA_INVALIDA", F.col("event_ts").isNull()),
     ("IMPORTE_INVALIDO", F.col("amount").isNull() | (F.col("amount") <= 0)),
     ("ESTADO_PAGO_INVALIDO", ~F.coalesce(F.col("response").isin(ESTADOS_PAGO), F.lit(False))),
     ("ORDEN_INEXISTENTE", F.col("_orden_existe").isNull())],
    ["payment_id", "order_id", "event_ts", "amount", "currency", "method", "provider", "response", "orden_aceptada"],
    "pagos")

# COMMAND ----------

def preparar_devoluciones(df):
    df = (df.withColumn("order_id", F.trim("order_id"))
            .withColumn("return_date", fecha("return_date", ["yyyy-MM-dd", "dd/MM/yyyy"]))
            .withColumn("quantity_returned", entero("quantity_returned"))
            .join(ids_ordenes_origen, "order_id", "left")
            .join(ordenes_ok, "order_id", "left")
            .withColumn("orden_aceptada", F.coalesce("orden_aceptada", F.lit(False))))
    w = W.partitionBy("order_id").orderBy("return_date", "return_id").rowsBetween(W.unboundedPreceding, 0)
    return (df.withColumn("_acumulado", F.sum("quantity_returned").over(w))
              .withColumn("fecha_anterior_pedido", F.col("return_date") < F.col("_fecha_pedido")))

devoluciones = procesar(
    "devoluciones", "devoluciones_raw", "return_id", preparar_devoluciones,
    [("FECHA_INVALIDA", F.col("return_date").isNull()),
     ("CANTIDAD_INVALIDA", F.col("quantity_returned").isNull() | (F.col("quantity_returned") <= 0)),
     ("ORDEN_INEXISTENTE", F.col("_orden_existe").isNull()),
     ("CANTIDAD_EXCEDE_PEDIDO", F.col("orden_aceptada") & (F.col("_acumulado") > F.col("_qty_pedida")))],
    ["return_id", "order_id", "return_date", "quantity_returned", "reason", "orden_aceptada", "fecha_anterior_pedido"],
    "devoluciones")

# COMMAND ----------

# MAGIC %md ## Facturas de proveedor (no son ventas)

# COMMAND ----------

facturas = procesar(
    "facturas_proveedor", "facturas_proveedor_raw", "invoice_id",
    lambda df: (df.withColumn("issued_date", fecha("issued_at", ["dd/MM/yyyy", "yyyy-MM-dd"]))
                  .withColumn("amount_local", decimal("amount_local"))
                  .withColumn("payment_state", F.upper(F.trim("payment_state")))
                  .join(ids_ordenes_origen.withColumnRenamed("order_id", "order_reference"), "order_reference", "left")
                  .withColumn("referencia_en_ordenes", F.coalesce("_orden_existe", F.lit(False)))),
    [("FECHA_INVALIDA", F.col("issued_date").isNull()),
     ("IMPORTE_INVALIDO", F.col("amount_local").isNull() | (F.col("amount_local") <= 0))],
    ["invoice_id", "customer_ref", "order_reference", "issued_date", "amount_local", "payment_state", "referencia_en_ordenes"],
    "facturas_proveedor")

# COMMAND ----------

# MAGIC %md ## Evidencia: conciliación N_origen = aceptados + rechazados + duplicados

# COMMAND ----------

spark.sql(f"DELETE FROM {SILVER}.conciliacion WHERE batch_id = :b", args={"b": BATCH_ID})
(spark.createDataFrame(resumen, "fuente string, batch_id string, n_origen long, n_aceptados long, "
                                "n_rechazados long, n_duplicados long, cuadra boolean")
 .withColumn("processed_ts", F.current_timestamp())
 .write.mode("append").saveAsTable(f"{SILVER}.conciliacion"))

display(spark.table(f"{SILVER}.conciliacion").filter(F.col("batch_id") == BATCH_ID).orderBy("fuente"))

# COMMAND ----------

# Rechazos y duplicados por fuente y motivo
display(spark.sql(f"""
SELECT fuente, categoria, reason_code, COUNT(*) AS registros
FROM {SILVER}.cuarentena WHERE batch_id = '{BATCH_ID}'
GROUP BY fuente, categoria, reason_code ORDER BY fuente, registros DESC"""))

# COMMAND ----------

# Control monetario base para conciliar con Gold
display(spark.sql(f"""
SELECT status, COUNT(*) AS ordenes, SUM(quantity) AS unidades, SUM(amount) AS monto
FROM {SILVER}.ordenes GROUP BY ROLLUP(status) ORDER BY status"""))
