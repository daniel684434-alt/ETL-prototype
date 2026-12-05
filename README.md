# Prototipo ETL para un modelo dimensional de ventas

Pipeline en Python que transforma Online Retail, el conjunto de transacciones de una tienda en línea del Reino Unido, en un almacén dimensional de SQLite para prácticas de modelado. El grano es una línea de producto por factura.

## Ejecutar

Usa Python 3.10 o posterior. Abre una terminal en la raíz del repositorio y activa un entorno virtual.

```bash
python -m pip install pandas openpyxl
python etl_dw_ventas.py
```

El script busca `Online Retail.xlsx` y `online_retail.csv` en la carpeta desde la que lo ejecutas y prioriza el Excel cuando ambos existen. El repositorio incluye el CSV. El programa genera `dw_ventas.db` en esa misma carpeta y reemplaza sus cinco tablas en cada ejecución.

## Modelo y flujo

```mermaid
flowchart TD
    A["CSV o XLSX"] --> B["Limpieza y tipificación"]
    B --> C["Dimensiones y claves sustitutas"]
    C --> D["Hechos de ventas en SQLite"]
    D --> E["Validaciones SQL"]
```

| Tabla | Contenido |
| --- | --- |
| `DIM_FECHA` | Año, trimestre, mes, semana y día |
| `DIM_HORA` | Hora, minuto y franja horaria |
| `DIM_PRODUCTO` | Código y descripción del producto |
| `DIM_CLIENTE` | Identificador, país, región y tipo de cliente. El identificador 0 representa cliente desconocido |
| `FACT_VENTAS` | Cantidad, precio unitario, valor bruto e indicador de cancelación. Se vincula con las cuatro dimensiones mediante claves sustitutas |

El proceso descarta filas con fecha inválida, identifica cancelaciones por el prefijo `C` de la factura y calcula el valor bruto como cantidad por precio unitario. El script imprime verificaciones del modelo al terminar. Puedes inspeccionar `dw_ventas.db` con SQLite o DB Browser for SQLite.

## Resultado de referencia

La ejecución original documentó 541.909 filas en `FACT_VENTAS` y 305 fechas, 774 horas, 4.070 productos y 4.373 clientes en sus dimensiones. Reportó 9.288 líneas marcadas como cancelación. Los resultados de otra ejecución dependen del archivo cargado. La ruta de ejecución se verificó con datos ficticios en SQLite.

## Fuente

[Online Retail, UCI Machine Learning Repository](https://archive.ics.uci.edu/dataset/352/online+retail). Chen, Sain y Guo, 2012.
