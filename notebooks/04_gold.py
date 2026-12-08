# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold – Modelo analítico, KPIs y conciliación Silver = Gold
# MAGIC
# MAGIC **Modelo:** 3 dimensiones (`dim_cliente`, `dim_producto`, `dim_ciudad`) y 3 hechos con grano explícito:
# MAGIC
# MAGIC | Tabla | Grano | Uso |
# MAGIC |---|---|---|
# MAGIC | `fact_ventas` | 1 fila por orden aceptada en Silver | Pedidos, ventas brutas, pagadas, devoluciones y netas |
# MAGIC | `fact_pagos` | 1 fila por pago de una orden aceptada | Tasa de rechazo de pagos |
# MAGIC | `fact_devoluciones` | 1 fila por devolución de una orden aceptada | Detalle de devoluciones |
# MAGIC
# MAGIC **Definiciones de negocio (no se mezclan):**
# MAGIC
# MAGIC | Concepto | Definición |
# MAGIC |---|---|
# MAGIC | Pedido registrado | Toda orden aceptada en `silver.ordenes`, cualquier status |
# MAGIC | Venta bruta | Orden con status **DELIVERED** (pedido entregado) |
# MAGIC | Venta pagada | Venta bruta con **al menos un pago APPROVED** |
# MAGIC | Devolución descontable | Devolución de una orden DELIVERED, valorada a `quantity_returned × unit_price` |
# MAGIC | Venta neta | Venta bruta − devoluciones descontables |
# MAGIC | Tasa de rechazo de pagos | Pagos DECLINED / total de pagos de órdenes aceptadas |
# MAGIC | Factura de proveedor | **No es venta**; queda fuera de estos hechos |
# MAGIC
# MAGIC **Limitación documentada:** los importes de pagos del dataset sintético no guardan relación con el monto de la orden, por eso "pagada" se define por la existencia de un pago aprobado y no por igualdad de importes.
# MAGIC
# MAGIC **Tolerancia de conciliación:** 0,01 USD (todos los importes son DECIMAL, sin errores de punto flotante).

# COMMAND ----------

SILVER = "workspace.silver"
GOLD = "workspace.gold"
TOLERANCIA = 0.01

# Gold se reconstruye completo desde Silver en cada ejecución (CREATE OR REPLACE):
# es reproducible y no toca Bronze ni usa DROP.

# COMMAND ----------

# MAGIC %md ## Dimensiones

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.dim_cliente AS
SELECT customer_id, name, city, country, segment, signup_date, email_valido
FROM {SILVER}.clientes
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.dim_producto AS
SELECT product_id, product_name, category, unit_price_usd, cost_usd, active, margen_negativo
FROM {SILVER}.productos
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.dim_ciudad AS
SELECT DENSE_RANK() OVER (ORDER BY country, city) AS city_key, city, country,
       COUNT(*) AS clientes
FROM {SILVER}.clientes
GROUP BY city, country
""")

# COMMAND ----------

# MAGIC %md ## Hechos

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.fact_ventas AS
WITH pagos AS (
  SELECT order_id,
         COUNT(*) AS n_pagos,
         SUM(CASE WHEN response = 'APPROVED' THEN 1 ELSE 0 END) AS n_pagos_aprobados,
         SUM(CASE WHEN response = 'DECLINED' THEN 1 ELSE 0 END) AS n_pagos_rechazados,
         SUM(CASE WHEN response = 'APPROVED' THEN amount ELSE 0 END) AS monto_pagos_aprobados
  FROM {SILVER}.pagos GROUP BY order_id),
dev AS (
  SELECT order_id, SUM(quantity_returned) AS unidades_devueltas
  FROM {SILVER}.devoluciones GROUP BY order_id),
base AS (
  SELECT o.order_id, o.order_date, o.customer_id, o.product_id, ci.city_key, c.city,
         o.channel, o.status, o.quantity, o.unit_price,
         o.amount AS monto_pedido,
         o.status = 'DELIVERED' AS es_venta,
         COALESCE(p.n_pagos_aprobados, 0) > 0 AS tiene_pago_aprobado,
         COALESCE(p.n_pagos, 0) AS n_pagos,
         COALESCE(p.n_pagos_rechazados, 0) AS n_pagos_rechazados,
         CAST(COALESCE(p.monto_pagos_aprobados, 0) AS DECIMAL(14,2)) AS monto_pagos_aprobados,
         CASE WHEN o.status = 'DELIVERED' THEN COALESCE(d.unidades_devueltas, 0) ELSE 0 END AS unidades_devueltas,
         o.promotion_code, o.updated_at, o.batch_id, o.source_file
  FROM {SILVER}.ordenes o
  LEFT JOIN {SILVER}.clientes c ON o.customer_id = c.customer_id
  LEFT JOIN {GOLD}.dim_ciudad ci ON c.city = ci.city AND c.country = ci.country
  LEFT JOIN pagos p ON o.order_id = p.order_id
  LEFT JOIN dev d ON o.order_id = d.order_id)
SELECT *,
       CAST(CASE WHEN es_venta THEN monto_pedido ELSE 0 END AS DECIMAL(14,2)) AS venta_bruta,
       CAST(CASE WHEN es_venta AND tiene_pago_aprobado THEN monto_pedido ELSE 0 END AS DECIMAL(14,2)) AS venta_pagada,
       CAST(unidades_devueltas * unit_price AS DECIMAL(14,2)) AS monto_devuelto,
       CAST(CASE WHEN es_venta THEN monto_pedido ELSE 0 END - unidades_devueltas * unit_price AS DECIMAL(14,2)) AS venta_neta
FROM base
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.fact_pagos AS
SELECT p.payment_id, p.order_id, CAST(p.event_ts AS DATE) AS fecha_pago, p.event_ts,
       p.method, p.provider, p.response, p.response = 'APPROVED' AS aprobado,
       p.amount, o.status AS status_orden, c.city
FROM {SILVER}.pagos p
JOIN {SILVER}.ordenes o ON p.order_id = o.order_id
LEFT JOIN {SILVER}.clientes c ON o.customer_id = c.customer_id
""")

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.fact_devoluciones AS
SELECT d.return_id, d.order_id, d.return_date, d.reason, d.quantity_returned,
       o.unit_price, CAST(d.quantity_returned * o.unit_price AS DECIMAL(14,2)) AS monto_devolucion,
       o.status AS status_orden, o.status = 'DELIVERED' AS descontable,
       d.fecha_anterior_pedido, c.city
FROM {SILVER}.devoluciones d
JOIN {SILVER}.ordenes o ON d.order_id = o.order_id
LEFT JOIN {SILVER}.clientes c ON o.customer_id = c.customer_id
""")

for t in ["dim_cliente", "dim_producto", "dim_ciudad", "fact_ventas", "fact_pagos", "fact_devoluciones"]:
    print(f"{t:20} {spark.table(f'{GOLD}.{t}').count():6} filas")

# COMMAND ----------

# MAGIC %md ## KPIs

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.kpi_resumen AS
WITH v AS (
  SELECT COUNT(*) AS pedidos_registrados,
         SUM(monto_pedido) AS monto_pedidos,
         SUM(CASE WHEN es_venta THEN 1 ELSE 0 END) AS ventas_n,
         SUM(venta_bruta) AS ventas_brutas,
         SUM(CASE WHEN es_venta AND tiene_pago_aprobado THEN 1 ELSE 0 END) AS ventas_pagadas_n,
         SUM(venta_pagada) AS ventas_pagadas,
         SUM(monto_devuelto) AS devoluciones,
         SUM(venta_neta) AS ventas_netas
  FROM {GOLD}.fact_ventas),
p AS (
  SELECT COUNT(*) AS pagos_total,
         SUM(CASE WHEN NOT aprobado THEN 1 ELSE 0 END) AS pagos_rechazados
  FROM {GOLD}.fact_pagos),
q AS (
  SELECT SUM(n_origen) AS registros_origen_ordenes,
         SUM(n_rechazados + n_duplicados) AS registros_excluidos_ordenes
  FROM {SILVER}.conciliacion WHERE fuente IN ('ordenes', 'ordenes_incremental'))
SELECT v.*, p.pagos_total, p.pagos_rechazados,
       ROUND(p.pagos_rechazados / p.pagos_total * 100, 2) AS tasa_rechazo_pagos_pct,
       ROUND(v.devoluciones / v.ventas_brutas * 100, 2) AS tasa_devolucion_pct,
       ROUND(q.registros_excluidos_ordenes / q.registros_origen_ordenes * 100, 2) AS ordenes_en_cuarentena_pct,
       current_timestamp() AS calculado_ts
FROM v, p, q
""")
display(spark.table(f"{GOLD}.kpi_resumen"))

# COMMAND ----------

# MAGIC %md ## Conciliación monetaria Silver = Gold (tolerancia 0,01 USD)
# MAGIC Cada valor Silver se calcula directamente desde las tablas Silver, con la misma definición de negocio, y se compara con Gold.

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {GOLD}.conciliacion_monetaria AS
WITH s AS (
  SELECT
    (SELECT SUM(amount) FROM {SILVER}.ordenes) AS pedidos,
    (SELECT SUM(amount) FROM {SILVER}.ordenes WHERE status = 'DELIVERED') AS venta_bruta,
    (SELECT SUM(p.amount) FROM {SILVER}.pagos p JOIN {SILVER}.ordenes o ON p.order_id = o.order_id
      WHERE p.response = 'APPROVED') AS pagos_aprobados,
    (SELECT SUM(d.quantity_returned * o.unit_price) FROM {SILVER}.devoluciones d
      JOIN {SILVER}.ordenes o ON d.order_id = o.order_id WHERE o.status = 'DELIVERED') AS devoluciones),
g AS (
  SELECT
    (SELECT SUM(monto_pedido) FROM {GOLD}.fact_ventas) AS pedidos,
    (SELECT SUM(venta_bruta) FROM {GOLD}.fact_ventas) AS venta_bruta,
    (SELECT SUM(amount) FROM {GOLD}.fact_pagos WHERE aprobado) AS pagos_aprobados,
    (SELECT SUM(monto_devuelto) FROM {GOLD}.fact_ventas) AS devoluciones,
    (SELECT SUM(venta_neta) FROM {GOLD}.fact_ventas) AS venta_neta),
filas AS (
  SELECT 'Pedidos registrados' AS concepto, s.pedidos AS silver, g.pedidos AS gold FROM s, g
  UNION ALL SELECT 'Venta bruta (DELIVERED)', s.venta_bruta, g.venta_bruta FROM s, g
  UNION ALL SELECT 'Pagos aprobados', s.pagos_aprobados, g.pagos_aprobados FROM s, g
  UNION ALL SELECT 'Devoluciones descontables', s.devoluciones, g.devoluciones FROM s, g
  UNION ALL SELECT 'Venta neta = bruta - devoluciones', s.venta_bruta - s.devoluciones, g.venta_neta FROM s, g)
SELECT concepto,
       CAST(silver AS DECIMAL(18,2)) AS valor_silver,
       CAST(gold AS DECIMAL(18,2)) AS valor_gold,
       CAST(ABS(silver - gold) AS DECIMAL(18,2)) AS diferencia,
       ABS(silver - gold) <= {TOLERANCIA} AS dentro_tolerancia
FROM filas
""")
display(spark.table(f"{GOLD}.conciliacion_monetaria"))

# COMMAND ----------

# MAGIC %md ## Advertencias de cobertura y calidad (para el dashboard)

# COMMAND ----------

display(spark.sql(f"""
SELECT 'Pagos de órdenes en cuarentena (excluidos de Gold)' AS advertencia,
       COUNT(*) AS registros
FROM {SILVER}.pagos p LEFT ANTI JOIN {SILVER}.ordenes o ON p.order_id = o.order_id
UNION ALL
SELECT 'Devoluciones de órdenes no entregadas (no se descuentan)', COUNT(*)
FROM {GOLD}.fact_devoluciones WHERE NOT descontable
UNION ALL
SELECT 'Devoluciones con fecha anterior al pedido', COUNT(*)
FROM {GOLD}.fact_devoluciones WHERE fecha_anterior_pedido
UNION ALL
SELECT 'Órdenes con más unidades devueltas que pedidas', COUNT(*)
FROM {GOLD}.fact_ventas WHERE unidades_devueltas > quantity
UNION ALL
SELECT 'Registros de órdenes en cuarentena (lote 1 + lote 2)', SUM(n_rechazados + n_duplicados)
FROM {SILVER}.conciliacion WHERE fuente IN ('ordenes', 'ordenes_incremental')
"""))

# COMMAND ----------

# MAGIC %md ## Traza de un pedido de origen a Gold (O000200)

# COMMAND ----------

display(spark.sql("""
SELECT 'bronze.ordenes_raw' AS capa, batch_id, CAST(quantity AS STRING) AS quantity, CAST(unit_price AS STRING) AS precio, status, NULL AS venta_neta
FROM workspace.bronze.ordenes_raw WHERE order_id = 'O000200'
UNION ALL
SELECT 'bronze.ordenes_cambios_raw', batch_id, CAST(quantity AS STRING), CAST(unit_price AS STRING), status, NULL
FROM workspace.bronze.ordenes_cambios_raw WHERE order_id = 'O000200'
UNION ALL
SELECT 'silver.ordenes', batch_id, CAST(quantity AS STRING), CAST(unit_price AS STRING), status, NULL
FROM workspace.silver.ordenes WHERE order_id = 'O000200'
UNION ALL
SELECT 'gold.fact_ventas', batch_id, CAST(quantity AS STRING), CAST(unit_price AS STRING), status, CAST(venta_neta AS STRING)
FROM workspace.gold.fact_ventas WHERE order_id = 'O000200'
"""))
