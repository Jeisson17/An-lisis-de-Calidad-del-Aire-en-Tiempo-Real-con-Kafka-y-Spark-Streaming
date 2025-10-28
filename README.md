# Analisis de Calidad del Aire en Tiempo Real con Kafka y Spark Streaming
Implementa un análisis de datos en tiempo real, la calidad del aire utilizando Kafka como sistema de mensajería distribuido y Spark como motor de procesamiento Problema: Monitoreo de calidad del aire es crucial para la salud y el medio ambiente. Solución: Una arquitectura basada en la robustez de Kafka para la ingesta y persistencia de datos.

Componentes Clave:

Generador de Datos (Python): Simula la emisión de lecturas de sensores de calidad del aire.
Apache Kafka: Actúa como un bus de mensajes de alto rendimiento, desacoplando el productor de datos del consumidor, y proporcionando persistencia y tolerancia a fallos.
Apache Spark Streaming (PySpark): Consume datos del topic de Kafka, aplica transformaciones, agregaciones en ventanas de tiempo y lógica de alerta.
Lenguajes/Tecnologías: Python, PySpark, Bash.
Características del Proyecto
Ingesta en Tiempo Real: Lectura continua de datos de calidad del aire.
Procesamiento Analítico: Cálculo de conteos, promedios y filtrado en ventanas de tiempo.
Detección de Alertas: Identificación de condiciones de PM2.5 elevadas.
Escalabilidad y Tolerancia a Fallos: Gracias a la naturaleza distribuida de Kafka y Spark.

air-quality-streaming/
├── data_generator.py
├── streaming_app.py
├── README.md
└── requirements.txt

Requisitos Previos
Antes de ejecutar el proyecto, asegúrate de tener instalados y configurados los siguientes componentes:

Java Development Kit (JDK) 8 o superior: Necesario para Kafka y Spark.
Apache ZooKeeper: Un servicio centralizado para mantener información de configuración, sincronizar, etc. Kafka lo requiere.
Apache Kafka: La plataforma de streaming de eventos.
Apache Spark 2.4.4: El motor unificado para el procesamiento de datos a gran escala. Asegúrate de que las variables de entorno SPARK_HOME y PATH estén configuradas correctamente.
Nota: Si tienes una versión de Spark diferente, asegúrate de ajustar el paquete de Kafka en spark-submit (spark-sql-kafka-0-10_2.11:<version>). Para Spark 2.4.x, la versión de Scala suele ser 2.11.
Python 3.x: Con pip para instalar las dependencias.

Configuración de Spark (Ejemplo en ~/.bashrc o ~/.profile)
bash
# Ejemplo de configuración para Spark 2.4.4
export SPARK_HOME=/opt/spark/spark-2.4.4-bin-hadoop2.7 # Ajusta esto a tu ruta de instalación
export PATH=$PATH:$SPARK_HOME/bin

Después de modificar el archivo, recarga la configuración: source ~/.bashrc o source ~/.profile.

Código Fuente
1. requirements.txt
Este archivo listará las dependencias de Python necesarias.

kafka-python
2. data_generator.py
python
import time
import json
from kafka import KafkaProducer
import random
from datetime import datetime

# --- Configuración de Kafka ---
KAFKA_BROKER = 'localhost:9092'
KAFKA_TOPIC = 'air_quality_stream'

# Inicialización del productor de Kafka
# value_serializer convierte el diccionario Python a una cadena JSON codificada en UTF-8
producer = KafkaProducer(
    bootstrap_servers=[KAFKA_BROKER],
    value_serializer=lambda v: json.dumps(v).encode('utf-8')
)

def generate_air_quality_data():
    """Genera un registro simulado de calidad del aire con datos aleatorios."""
    
    # Ciudades de ejemplo
    city = random.choice(['Buenos Aires', 'Cordoba', 'Rosario', 'Mendoza', 'Salta'])
    
    # ID de sensor aleatorio
    sensor_id = f"SENSOR_{random.randint(100, 999)}"
    
    # Marca de tiempo actual en formato ISO
    timestamp = datetime.now().isoformat()
    
    # Simulación de diferentes parámetros de calidad del aire con valores realistas
    pm25 = round(random.uniform(5.0, 50.0), 2)  # Partículas PM2.5 (ug/m3)
    pm10 = round(random.uniform(10.0, 100.0), 2) # Partículas PM10 (ug/m3)
    o3 = round(random.uniform(20.0, 80.0), 2)   # Ozono O3 (ppb)
    co = round(random.uniform(0.1, 5.0), 2)     # Monóxido de Carbono CO (ppm)
    no2 = round(random.uniform(5.0, 40.0), 2)   # Dióxido de Nitrógeno NO2 (ppb)
    
    # Determinar el nivel de calidad del aire basado en umbrales simplificados
    # Esto es una simplificación, los índices reales son más complejos.
    if pm25 > 35 or pm10 > 75 or o3 > 70 or co > 3 or no2 > 30:
        quality = "Unhealthy"
    elif pm25 > 25 or pm10 > 50 or o3 > 50 or co > 2 or no2 > 20:
        quality = "Moderate"
    else:
        quality = "Good"

    # Estructura del diccionario de datos
    data = {
        'timestamp': timestamp,
        'city': city,
        'sensor_id': sensor_id,
        'pm25': pm25,
        'pm10': pm10,
        'o3': o3,
        'co': co,
        'no2': no2,
        'air_quality': quality
    }
    return data

if __name__ == "__main__":
    print(f"Iniciando generador de datos para el topic '{KAFKA_TOPIC}' en {KAFKA_BROKER}...")
    try:
        while True:
            # Generar datos y enviarlos a Kafka
            data = generate_air_quality_data()
            producer.send(KAFKA_TOPIC, value=data)
            print(f"Enviado: Ciudad: {data['city']}, PM2.5: {data['pm25']}, Calidad: {data['air_quality']}")
            
            # Esperar un tiempo aleatorio antes de enviar el siguiente dato
            time.sleep(random.uniform(1, 3)) # Envía datos cada 1-3 segundos
    except KeyboardInterrupt:
        # Manejo de la interrupción por teclado (Ctrl+C)
        print("\nGenerador de datos detenido.")
        producer.close() # Cierra el productor de Kafka limpiamente

3. streaming_app.py
python
from pyspark.sql import SparkSession
from pyspark.sql.functions import from_json, col, window
from pyspark.sql.types import StructType, StructField, StringType, DoubleType, TimestampType

# --- Configuración de Kafka ---
KAFKA_BROKER = 'localhost:9092'
KAFKA_TOPIC = 'air_quality_stream'

# --- Esquema de los datos de calidad del aire ---
# Es crucial definir el esquema para que Spark pueda parsear correctamente el JSON
schema = StructType([
    StructField("timestamp", StringType()), # Se convertirá a TimestampType más adelante
    StructField("city", StringType()),
    StructField("sensor_id", StringType()),
    StructField("pm25", DoubleType()),
    StructField("pm10", DoubleType()),
    StructField("o3", DoubleType()),
    StructField("co", DoubleType()),
    StructField("no2", DoubleType()),
    StructField("air_quality", StringType())
])

# --- Inicializar SparkSession ---
# .appName define el nombre de la aplicación Spark
spark = SparkSession.builder \
    .appName("AirQualityStreaming") \
    .getOrCreate()

# Reducir la verbosidad de los logs de Spark para una salida más limpia
spark.sparkContext.setLogLevel("WARN")

# --- Leer datos del topic de Kafka ---
# spark.readStream define una fuente de streaming
kafka_df = spark.readStream \
    .format("kafka") \
    .option("kafka.bootstrap.servers", KAFKA_BROKER) \
    .option("subscribe", KAFKA_TOPIC) \
    .load()

# --- Procesamiento de los datos crudos de Kafka ---
# 1. Seleccionar el campo 'value' (que contiene nuestro JSON) y castearlo a String.
# 2. Parsear la cadena JSON usando el esquema definido.
parsed_df = kafka_df.selectExpr("CAST(value AS STRING)") \
    .select(from_json(col("value"), schema).alias("data")) \
    .select("data.*") # Extraer todos los campos del JSON parseado

# --- Transformaciones Adicionales ---
# Convertir la columna 'timestamp' de String a TimestampType
# Añadir un watermark para manejar datos que llegan tarde en ventanas de agregación.
# Los eventos que llegan más de 1 minuto tarde para su ventana serán ignorados.
parsed_df = parsed_df.withColumn("timestamp", col("timestamp").cast(TimestampType())) \
                     .withWatermark("timestamp", "1 minute")

# --- Procesamiento 1: Conteo de ciudades por nivel de calidad del aire en ventanas de 30 segundos ---
# Agregación en ventana: Cuenta cuántas mediciones de cada calidad (Good, Moderate, Unhealthy) hay por ciudad
# dentro de ventanas deslizantes de 30 segundos.
city_quality_counts = parsed_df \
    .groupBy(window(col("timestamp"), "30 seconds"), col("city"), col("air_quality")) \
    .count() \
    .orderBy("window", "city", "air_quality") # Ordenar para mejor visualización en la consola

# --- Procesamiento 2: Promedio de PM2.5 por ciudad en ventanas de 1 minuto ---
# Agregación en ventana: Calcula el promedio de PM2.5 por ciudad en ventanas de 1 minuto.
pm25_avg_per_city = parsed_df \
    .groupBy(window(col("timestamp"), "1 minute"), col("city")) \
    .agg({"pm25": "avg"}) \
    .withColumnRenamed("avg(pm25)", "avg_pm25") \
    .orderBy("window", "city")

# --- Procesamiento 3: Alerta simple si PM2.5 excede un umbral (ej. 40 ug/m3) ---
# Filtrado: Selecciona solo los registros donde PM2.5 supera el umbral.
# Esto simula una alerta rápida sobre condiciones peligrosas.
pm25_alert = parsed_df \
    .filter(col("pm25") > 40) \
    .select(col("timestamp"), col("city"), col("pm25"), col("air_quality")) \
    .orderBy(col("timestamp").desc()) # Ordenar para ver las alertas más recientes primero


print("Iniciando Spark Streaming. Esperando datos de Kafka...")

# --- Definición de Sinks de Salida (Escritura de los resultados) ---

# Salida del Procesamiento 1 (Conteo de ciudades por calidad)
# outputMode("complete") muestra el estado completo y actualizado de la agregación en cada trigger.
# trigger(processingTime="15 seconds") define la frecuencia con la que Spark procesará nuevos datos.
query1 = city_quality_counts \
    .writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") # Asegura que las columnas largas no se truncan
    .trigger(processingTime="15 seconds") \
    .start()

# Salida del Procesamiento 2 (Promedio de PM2.5 por ciudad)
query2 = pm25_avg_per_city \
    .writeStream \
    .outputMode("complete") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="30 seconds") \
    .start()

# Salida del Procesamiento 3 (Alertas PM2.5)
# outputMode("update") muestra solo las filas que han sido actualizadas o añadidas en el micro-batch actual.
# Es útil para alertas donde solo nos interesan los nuevos eventos que cumplen la condición.
query3 = pm25_alert \
    .writeStream \
    .outputMode("update") \
    .format("console") \
    .option("truncate", "false") \
    .trigger(processingTime="5 seconds") \
    .start()

# Esperar la terminación de todas las consultas de streaming.
# Esto mantiene la aplicación Spark ejecutándose hasta que se detenga manualmente (Ctrl+C).
spark.streams.awaitAnyTermination()

Instrucciones de Ejecución
Sigue estos pasos cuidadosamente para poner en marcha el sistema:

Paso 1: Iniciar ZooKeeper (Terminal 1)
Apache Kafka depende de ZooKeeper. Inícialo primero:

# Navega a tu directorio de instalación de Kafka (donde está el bin)
cd /opt/kafka/kafka_2.11-2.4.1 # Ajusta a tu ruta

# Inicia ZooKeeper en segundo plano
bin/zookeeper-server-start.sh config/zookeeper.properties
Verás logs de ZooKeeper. Deja esta terminal abierta.
Paso 2: Iniciar el Servidor Kafka (Terminal 2)
En una nueva terminal:

# Navega a tu directorio de instalación de Kafka
cd /opt/kafka/kafka_2.11-2.4.1 # Ajusta a tu ruta

# Inicia el servidor Kafka en segundo plano
bin/kafka-server-start.sh config/server.properties
Verás logs del servidor Kafka. Deja esta terminal abierta.
Paso 3: Crear el Topic de Kafka (Terminal 3 o cualquiera)
En una nueva terminal, crea el topic donde se publicarán los datos de calidad del aire:

# Navega a tu directorio de instalación de Kafka
cd /opt/kafka/kafka_2.11-2.4.1 # Ajusta a tu ruta

# Crea el topic 'air_quality_stream'
bin/kafka-topics.sh --create --bootstrap-server localhost:9092 --replication-factor 1 --partitions 1 --topic air_quality_stream

# Verifica que el topic se ha creado (opcional)
bin/kafka-topics.sh --list --bootstrap-server localhost:9092
Deberías ver air_quality_stream en la lista. Puedes cerrar esta terminal si quieres, o usarla para los siguientes pasos.
Paso 4: Instalar Dependencias de Python
Asegúrate de tener Python 3 y pip instalados. En el directorio raíz de tu proyecto (air-quality-streaming/):

pip3 install -r requirements.txt
Paso 5: Iniciar el Generador de Datos (Terminal 4)
En una nueva terminal, navega al directorio del proyecto y ejecuta el script del generador:

cd /path/to/your/air-quality-streaming # Ajusta a tu ruta
python3 data_generator.py
Deberías empezar a ver mensajes como "Enviado: Ciudad: Buenos Aires, PM2.5: 25.45, Calidad: Moderate".
Deja esta terminal abierta y el script ejecutándose.
Paso 6: Iniciar la Aplicación de Spark Streaming (Terminal 3 o una nueva)
En una terminal, navega al directorio del proyecto y ejecuta la aplicación Spark. ¡Asegúrate de usar el comando completo con el parámetro --packages!

cd /path/to/your/air-quality-streaming # Ajusta a tu ruta
spark-submit --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.4 streaming_app.py
Ajuste de spark-sql-kafka-0-10_2.11:2.4.4:

2.11 es la versión de Scala con la que se compiló Spark 2.4.x.
2.4.4 es la versión de Spark que estamos usando.
Si tu versión de Spark es diferente (ej. 3.x), ajusta este número de versión (2.4.4) y la versión de Scala (2.11 a 2.12 si es Spark 3.x). Consulta la documentación oficial de Spark para la compatibilidad de conectores de Kafka.
Verás muchos logs de Spark al principio. Después de unos segundos, deberías empezar a ver las tablas de resultados de tus tres consultas de streaming (city_quality_counts, pm25_avg_per_city, pm25_alert) apareciendo y actualizándose en esta terminal.

Deja esta terminal abierta y el script ejecutándose.

Observación y Monitoreo (Opcional)
Spark UI: Mientras streaming_app.py se ejecuta, puedes acceder a la interfaz de usuario web de Spark en tu navegador a través de http://<IP_DE_TU_MAQUINA>:4040. Aquí podrás ver los detalles de tu aplicación Spark, los jobs, stages, tareas y uso de recursos. (Asegúrate de que la configuración de red de tu máquina virtual permita el acceso a este puerto desde tu sistema anfitrión, como se explicó anteriormente).
Detener el Proyecto
Para detener todos los componentes:

En cada terminal donde un script o servidor se esté ejecutando, presiona Ctrl + C.
Si deseas limpiar los logs de Kafka y ZooKeeper para empezar de cero (opcional):

sudo rm -rf /tmp/kafka-logs /tmp/zookeeper
