# Taller 3 – ETL con Arquitectura Medallion en Databricks (Retail Andino 360)

**Universidad de las Fuerzas Armadas ESPE** · Modelado Avanzado de Base de Datos · Segundo Parcial
**Grupo 5:** Mirley Ñacato, David Sangoquiza, Michael Tonato
**Docente:** Ing. Paul Díaz

## Contenido

| Archivo | Descripción |
|---|---|
| `notebooks/01_bronze.py` | Ingesta a Bronze (append, trazabilidad, `control_cargas`, parámetro `batch_id`) |
| `notebooks/02_silver.py` | Limpieza, reglas de calidad, cuarentena con `reason_code` y conciliación |
| `notebooks/03_incremental.py` | Carga incremental del lote 2 con `MERGE` idempotente y esquema variable |
| `notebooks/04_gold.py` | Modelo analítico (dimensiones y hechos), KPIs y conciliación Silver = Gold |

## Orden de ejecución (Job "ETL Retail Andino 360 – G5")

1. `bronze_lote01` → `01_bronze` con `batch_id = LOTE_01`
2. `silver` → `02_silver` con `batch_id = LOTE_01`
3. `bronze_lote02` → `01_bronze` con `batch_id = LOTE_02`
4. `incremental` → `03_incremental` con `batch_id = LOTE_02`
5. `gold` → `04_gold`

Entorno: Databricks Free Edition, Unity Catalog (`workspace`), tablas Delta y cómputo Serverless.
Los archivos fuente se cargan en el Volume `/Volumes/workspace/bronze/taller_retail`.

## Resultados principales

- Conciliación por fuente: N_origen = aceptados + rechazados + duplicados (órdenes: 5.006 = 4.716 + 284 + 6).
- Lote 2: 98 órdenes insertadas y 48 actualizadas; la reejecución no produjo cambios.
- Gold: venta bruta $1.448.516,35 · venta neta $1.427.315,57 · tasa de rechazo de pagos 33,18 %.
- Conciliación Silver = Gold con diferencia 0,00.
