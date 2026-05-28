# Retail Data Pipeline: Modern Data Architecture with Azure & Databricks

# (VERSIÓN EN ESPAÑOL MÁS ABAJO)

In a competitive retail environment, data fragmentation is often the primary obstacle to strategic decision-making. This project details the implementation of an end-to-end data architecture designed to break down information silos between transactional systems (sales) and product catalogs (API). Leveraging a Medallion architecture on Azure, I developed a robust pipeline that automates data ingestion, cleaning, and transformation, enabling the commercial management team to access consolidated billing metrics through a unified and scalable environment.

## Business Context
The project is set within a retail company specializing in the sale of technology products (both e-commerce and brick-and-mortar stores). The business manages a dynamic catalog and a significant daily volume of transactions. To maintain competitiveness, the commercial management team requires an agile and centralized way to analyze sales performance.

## Problem Statement
Currently, operational business data is fragmented across different systems and formats:
* **Sales/Transaction Data:** Exported daily as CSV flat files, containing detailed purchase orders.
* **Product Catalog Data:** Managed through a modern system that provides information in JSON format, detailing product specifications and their respective categories.

Because the data is isolated ("data silos") and exists in heterogeneous formats, the Business Intelligence team cannot efficiently perform direct queries. There is no automated mechanism to unify sales data with the product catalog to answer critical strategic questions, such as: Which product categories generate the highest revenue for the business?

## Project Objective
Design and implement a robust, automated data engineering pipeline to ingest, clean, unify, and transform sales (CSV) and product (JSON) data. The final output will be consolidated into an optimized analytical destination, enabling agile responses to business questions regarding revenue by category.

## Architecture diagram
![1](1.png)

## Data Sources and Ingestion
The pipeline is designed to process information from two heterogeneous sources that simulate a real production environment:

### Source A: Sales Transactions (Structured Data)

* **Type:** Synthetic dataset custom-generated to simulate the business's transactional behavior.

* **Format:** Comma-separated values file (.csv).

* **Main Schema:** sale_id, date, product_id, quantity, unit_price, customer_id.

### Source B: Product Catalog (Semi-structured Data)

* **Type:** REST API simulated through an external data mocking platform.

* **Format:** Semi-structured object (.json).

* **Ingestion Mechanism:** Via Azure Data Factory (ADF), using a Linked Service configured to connect to the API endpoint and extract the JSON file in an automated manner.


## Storage Strategy: Azure Blob Storage
As the central repository for the Data Lake, an Azure Storage Account was implemented using a Medallion architecture pattern, segmenting data into four independent containers to ensure isolation and traceability:

* **Bronze (Raw / Ingestion Layer):** The landing zone where sales CSV files and API JSON files are stored in their original, raw format, preserving the full history without any modifications.

* **Silver (Cleansed / Enriched Layer):** A container where data is stored after undergoing cleaning, data typing, deduplication, and structuring processes. The chosen storage format is Delta Lake, leveraging its ACID transaction capabilities and Time Travel functionality.

* **Error (Isolation / Quarantine Layer):** A critical Data Governance zone. All anomalous or questionable records detected during the validation and quality rule checks applied during the transition from Bronze to Silver are automatically diverted here, preventing corruption of the clean Data Lake.

* **Gold (Curated / Analytical Layer):** The final container housing datasets that are aggregated and modeled according to business rules. As with the Silver layer, the Delta format is used to optimize query performance.


## Analytical Destination and Consumption
To address the business question (Which product categories generate the highest revenue?), a high-availability analytical destination was consolidated:

* **Catalog Registration:** The final table from the Gold layer is exposed directly through the Azure Databricks Catalog (Hive Metastore or Unity Catalog). This decouples physical storage from the consumption layer, allowing the entity to be registered as a managed table.

* **Consumption and BI:** By making the table available in the Databricks catalog, native, direct, and low-latency integration is facilitated with visualization tools such as Power BI or SQL query tools for data analysts.


## List of Transformations Performed
Data processing was divided into incremental phases based on the Medallion architecture, applying the following logical transformations:

1. Standardization and Type Casting (Bronze to Silver):

* Conversion of the cantidad field to IntegerType.

* Conversion of the precio_unitario field to FloatType.

* Parsing the date field to DateType to ensure temporal consistency.

2. Validation and Data Quality (Isolation Filter):

* Creation of a descriptive conditional column (motivo_error) to classify anomalous records.

* Routing of rows with critical failures to the Error layer and clearing the auxiliary column for the Silver layer.

3. Primary Key Adjustment and Data Joining (Silver to Gold):

* ID Offset Adjustment: Arithmetic correction of the product identifier in the sales table (id_producto = id_producto - 100) to ensure referential integrity with the product catalog.

* Unification (Join): Inner Join operation between Sales and Products using the corrected underlying keys.

4. Analytical Aggregation (Gold Layer):

* Calculation of the derived field total_venta using the operation: total_venta = cantidad * precio_unitario.

* Grouping by the category field.

* Mathematical aggregations using native Spark functions: sum (for revenue and units), count (transaction volume), and decimal truncation using round.

* Descending order sorting based on generated revenue.

## Implementation Details (Databricks)
Big Data processing development was centralized in Azure Databricks using PySpark. Below are the critical code snippets that resolve the business logic:

**Connection and Loading Configuration**
For the initial ingestion from Azure Blob Storage, account credentials were configured within the Spark context, and the sources were read using their respective format connectors:
![2](2.png)
![3](3.png)

**Gold Layer Processing and Modeling**
The final calculation to address the business need unifies the two data sources processed in the Silver layer, performs the modeling of business metrics, and exposes the results both in the file system and in the Azure Databricks data catalog:
![4](4.png)

## Data Quality Controls and Results
To ensure the final analytical report was not skewed by corrupted, broken, or null data, a strict conditional validation framework was designed and implemented within the pipeline flow.

**Validation Rules Applied**
Using the F.when() analytical function, the following business rules were evaluated in the datasets:

* For the Ventas Dataset:

Invalid Quantity: cantidad <= 0.

Missing Price: precio_unitario with null values (isNull()).

Temporal Inconsistency: fecha is null or contains syntactic casting errors.

* For the Producto Dataset:

Impossible Stock: stock < 0 (negative values).

Missing Critical Attribute: nombre_producto is empty (" ").

## Error Routing Strategy and Results
Records that failed one or more rules were isolated from production data through a symmetric filtering process:
![5](5.png)

Both clean production data and quarantined records were persisted independently in their respective Azure Blob Storage containers (silver and errors), using the Delta Lake transactional format with the overwriteSchema option enabled to prevent failures in the event of future source schema evolutions.

**Data Quality Process Results:**
During pipeline execution tests, the system audited all input records. The automated isolation prevented these corrupted records from skewing the company's final revenue calculation, successfully routing them to the quarantine container for subsequent auditing and re-processing by the source teams.


## Automation and Orchestration
To ensure the business has up-to-date revenue data at the start of each workday, the entire pipeline was automated and integrated within Azure Data Factory (ADF).

* Orchestration Mechanism: An ADF pipeline was designed to use an initial extraction activity to deposit the API JSON file into the Storage Account, followed by a native Databricks activity (Notebook Activity) that sequentially triggers the transformation and analytical ingestion script developed in PySpark.

* Trigger Type: A Schedule Trigger was configured.

* Frequency and Timing: Daily execution, fixed and scheduled for 02:00 AM.

* Scheduling Justification: Early morning was selected to ensure that Big Data processing occurs outside of peak business operating hours. This minimizes the impact on source systems and guarantees that when business analysts and sales management connect to their Power BI dashboards in the morning, the previous day's data is already consolidated, cleaned, and available in the Gold layer.

## Screeshots
![6](6.png)
![7](7.png)
![8](8.png)
![9](9.png)


# (ESPAÑOL)

# Pipeline de Datos para Retail: Arquitectura de Datos Moderna con Azure y Databricks
En un entorno minorista competitivo, la fragmentación de datos suele ser el principal obstáculo para la toma de decisiones estratégicas. Este proyecto detalla la implementación de una arquitectura de datos integral (end-to-end) diseñada para romper los silos de información entre los sistemas transaccionales (ventas) y los catálogos de productos (API). Mediante el uso de una arquitectura Medallion en Azure, desarrollé un pipeline robusto que automatiza la ingesta, limpieza y transformación de datos, permitiendo que el equipo de gestión comercial acceda a métricas de facturación consolidadas a través de un entorno unificado y escalable.

## Contexto del Negocio
El proyecto se enmarca en una empresa de Retail especializada en la venta de productos
tecnológicos (e-commerce / tiendas físicas). El negocio maneja un catálogo dinámico y un
volumen considerable de transacciones diarias. Para mantener la competitividad, la gerencia
comercial requiere analizar el rendimiento de las ventas de manera ágil y centralizada.

## Problema a Resolver
Actualmente, la información operativa del negocio se encuentra fragmentada en diferentes
sistemas y formatos:
1. **Datos de Ventas/Transacciones:** Se exportan diariamente en archivos planos de tipo
CSV, conteniendo el detalle de las órdenes de compra.
2. **Datos del Catálogo de Productos:** Se gestionan mediante un sistema moderno que
entrega la información en formato JSON, detallando las características de los productos
y sus respectivas categorías.

Al estar los datos aislados ("silos de información") y en formatos heterogéneos, el equipo de
Business Intelligence no puede realizar consultas directas de manera eficiente. No existe un
mecanismo automatizado que unifique las ventas con el catálogo para responder a preguntas
estratégicas críticas, tales como: ¿Cuáles son las categorías de productos que más
facturan en el negocio?

## Objetivo del Proyecto
Diseñar e implementar un pipeline de ingeniería de datos robusto y automatizado que ingeste,
limpie, unifique y transforme los datos de ventas (CSV) y productos (JSON). El resultado final
se consolidará en un destino analítico optimizado para responder de forma ágil a las preguntas
de negocio sobre facturación por categoría.

## Diagrama
![1](1.png)

## Orígenes de Datos e Ingesta
El pipeline está diseñado para procesar información de dos fuentes heterogéneas que simulan
un entorno productivo real:
**Fuente A:** Transacciones de Ventas (Datos Estructurados)
* Tipo: Dataset sintético generado a medida para simular el comportamiento
transaccional del negocio.
* Formato: Archivo de texto delimitado por comas (.csv).
* Esquema principal: id_venta, fecha, id_producto, cantidad, precio_unitario,
cliente_id
**Fuente B:** Catálogo de Productos (Datos Semiestructurados)
* Tipo: API REST simulada a través de una plataforma de mocking de datos
externos.
* Formato: Objeto semiestructurado (.json).
* Mecanismo de Ingesta: Mediante Azure Data Factory (ADF), utilizando un Linked
Service configurado para conectarse al endpoint de la API y extraer el archivo
JSON de manera automatizada.


## Estrategia de Almacenamiento: Azure Blob Storage
Como repositorio centralizada del Data Lake, se implementó una Azure Storage Account
estructurada bajo el patrón de arquitectura Medallion, segmentando los datos en cuatro
contenedores independientes para garantizar el aislamiento y la trazabilidad:
1. bronze (Capa Raw / Ingesta): Zona de aterrizaje (Landing Zone) donde se depositan los
archivos CSV de ventas y JSON de la API en su formato original y crudo, preservando
el histórico sin modificaciones.
2. silver (Capa Cleansed / Enriquecida): Contenedor donde se almacenan los datos tras
los procesos de limpieza, tipado, deduplicación y estructuración. El formato de
almacenamiento elegido es Delta Lake, aprovechando sus capacidades de
transacciones ACID y viaje en el tiempo (Time Travel).
3. error (Capa de Aislamiento / Cuarentena): Zona crítica de Gobierno de Datos. Aquí se
desvían de forma automatizada todos aquellos registros anómalos o dudosos
detectados durante las reglas de validación y calidad aplicadas en la transición de
Bronze a Silver, evitando la corrupción del Data Lake limpio.
4. gold (Capa Curated / Analítica): Contenedor final que alberga los datasets agregados y
modelados según las reglas de negocio. Al igual que en Silver, se utiliza el formato
Delta para optimizar el rendimiento de las consultas.

## Destino Analítico y Consumo
Para resolver la pregunta de negocio (¿Cuáles son las categorías de productos que más
facturan?), se consolidó un destino analítico de alta disponibilidad:
Registro en Catálogo: La tabla final de la capa Gold se expone directamente a través
del Catálogo de Azure Databricks (Hive Metastore o Unity Catalog). Esto desacopla el
almacenamiento físico de la capa de consumo, permitiendo registrar la entidad como
una tabla administrada.
Consumo y BI: Al estar la tabla disponibilizada en el catálogo de Databricks, se facilita
una integración nativa, directa y de baja latencia con herramientas de visualización
como Power BI o herramientas de consulta SQL para analistas de datos.

## Listado de Transformaciones Realizadas
El procesamiento de datos se dividió en fases incrementales basadas en la arquitectura
Medallion, aplicando las siguientes transformaciones lógicas:

1. Estandarización y Casteo de Tipos (Bronze a Silver):
* Conversión del campo cantidad a entero (IntegerType).
* Conversión del campo precio_unitario a punto flotante (FloatType).
* Parseo del campo fecha a tipo fecha (DateType) para asegurar la consistencia
temporal.

2. Validación y Data Quality (Filtro de Aislamiento):
* Creación de una columna condicional descriptiva (motivo_error) para clasificar
registros anómalos.
* Derivación de filas con fallas críticas a la capa de errores y limpieza de la
columna auxiliar para la capa silver.

3. Ajuste de Claves Primarias y Cruzado de Datos (Silver a Gold):
* Ajuste de Desfase de IDs: Corrección aritmética del identificador de producto en
la tabla de ventas (id_producto = id_producto - 100) para garantizar la integridad
referencial con la tabla de productos.
* Unificación (Join): Operación de Inner Join entre Ventas y Productos utilizando
las claves subyacentes corregidas.

4. Agregación Analítica (Capa Gold):
* Cálculo del campo derivado total_venta mediante la operación:
total_venta = cantidad x precio_unitario
* Agrupación por el campo categoria.
* Agregaciones matemáticas utilizando funciones nativas de Spark: sum (para
ingresos y unidades), count (volumen de transacciones) y truncado decimal con
round.
* Ordenamiento descendente según los ingresos generados.


## Detalles de Implementación (Databricks)
El desarrollo del procesamiento de Big Data se centralizó en Azure Databricks utilizando
PySpark. A continuación, se detallan los fragmentos de código críticos que resuelven la lógica
del negocio:

**Configuración de Conexión y Carga**
Para la ingesta inicial desde el almacenamiento de objetos de Azure (Azure Blob Storage), se
configuraron las credenciales de la cuenta dentro del contexto de Spark y se leyeron las
fuentes utilizando sus respectivos conectores de formato:
![2](2.png)
![3](3.png)

**Procesamiento y Modelado Capa Gold**
El cálculo final para responder a la necesidad del negocio unifica las dos fuentes de datos
procesadas en la capa Silver, realiza el modelado de las métricas comerciales y expone los
resultados tanto en el sistema de archivos como en el catálogo de datos de Azure Databricks:
![4](4.png)


## Controles de Calidad de Datos (Data Quality) y Resultados
Para asegurar que el reporte analítico final no contara con desvíos provocados por datos
corruptos, rotos o nulos, se diseñó e implementó un framework de validación condicional
estricto dentro del flujo del pipeline.

**Reglas de Validación Aplicadas** 
Mediante la función analítica F.when(), se evaluaron las siguientes reglas de negocio en los
sets de datos:

**Para el Dataset de Ventas:**
* Cantidad Inválida: cantidad <= 0.
* Precio Ausente: precio_unitario con valores nulos (isNull()).
* Inconsistencia Temporal: fecha nula o con errores de casteo sintáctico.

**Para el Dataset de Productos:**
* Stock Imposible: stock < 0 (valores negativos).
* Atributo Crítico Ausente: nombre_producto vacío (" ").


## Estrategia de Ruteo de Errores y Resultados
Los registros que fallaron en una o más reglas se aislaron de los datos productivos mediante un
proceso de filtrado simétrico:
![5](5.png)

Tanto los datos limpios de producción como los registros en cuarentena fueron persistidos de
forma independiente en sus respectivos contenedores de Azure Blob Storage (silver y
errores), utilizando el formato transaccional Delta Lake con la opción overwriteSchema
activa para prevenir rupturas ante eventuales evoluciones de los esquemas de origen.


**Resultados del Proceso de Calidad:** Durante las pruebas de ejecución del pipeline, el
sistema auditó la totalidad de los registros de entrada. El aislamiento automático impidió
que estos registros corruptos alteraran el cálculo de ingresos finales de la compañía,
enviándolos exitosamente al contenedor de cuarentena para su posterior auditoría y
re-procesamiento por parte de los equipos de origen.


## Automatización y Orquestación
Para garantizar que el negocio disponga de los datos de facturación actualizados al inicio de
cada jornada laboral, el pipeline completo fue automatizado e integrado dentro de Azure Data
Factory (ADF).
* Mecanismo de Orquestación: Se diseñó un pipeline en ADF que utiliza una actividad de
extracción inicial para depositar el archivo JSON de la API en el Storage Account,
seguida de una actividad nativa de Databricks (Notebook Activity) que dispara de forma
secuencial el script de transformación e ingesta analítica desarrollado en PySpark.
* Tipo de Trigger: Se configuró un Schedule Trigger (Disparador por Planificación de
Horarios).
* Frecuencia y Horario: Ejecución diaria, programada de forma fija a las 02:00 AM.
* Justificación del Horario: Se seleccionó la madrugada para asegurar que el
procesamiento de Big Data ocurra fuera de las horas pico de operación comercial. Esto
minimiza el impacto en los sistemas de origen y garantiza que cuando los analistas de
negocio y la gerencia comercial se conecten a sus tableros de Power BI por la mañana,
los datos del día anterior ya estén consolidados, limpios y disponibles en la capa Gold.

## CAPTURAS
![6](6.png)
![7](7.png)
![8](8.png)
![9](9.png)