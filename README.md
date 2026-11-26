# Migración de estructura de datos de Hadoop a Kafka

Proyecto de laboratorio desplegado en Docker con **Apache Kafka 4.0 con Kraft** que simula la lectura de telemetria de una empresa de transporte frigorifico.

En este proyecto se muestran las capacidades de kafka para gestionar datos en tiempo real y como funcionan su estructura por topics y particiones.

*Estructura del proyecto*

kafka-cadena-frio-5074/
├── docker-compose.yml                  
├── requirements.txt                    
├── README.md                           
├── src/
│   ├── productor_frio.py               
│   └── consumidor_alertas.py          
└── evidencias/
    ├── E1_topic_describe.txt           
    ├── E2_productor_salida.txt         
    ├── E3A_group_antes_fallo.txt       
    ├── E3B_group_despues_fallo.txt     
    └── alertas_detectadas.log

## Instrucciones de ejecución

El proyecto necesita de estas dependencias ante de ejecutarse: 

 - Docker Engine / Docker Desktop y Docker Compose v2 operativos.

 - Python 3.10 o superior.

### 1. docker-compose.yml

Despliegue del contenedor de docker

```docker compose up -d```

Creacion del topic "telemetria-frio"

```docker exec -it kafka-kraft-5074 /opt/kafka/bin/kafka-topics.sh 
--bootstrap-server localhost:9092 
--create --topic telemetria-frio --partitions 3 --replication-factor 1```

### 2. Python y ejecución

Instalación de entorno virtual y dependencias

```python -m venv .venv```
```pip install -r requirements.txt```

Abrir dos terminales e iniciar dos instancias del consumidor en paralelo

```python src/consumidor_alertas.py```

En una tercera terminal, lanzar el productor de telemetria

```python src/productor_frio.py```

## Apartado Técnico

### HDFS frente a Kafka

En la arquitectura de FrioSur, cada camion escribía un fichero CSV directamente sobre HDFS. Debido a que el Namenode guarda en memoria RAM todo el directorio y los metadatos de los archivos, la acumulación de miles de registros saturan la memoria del Namenode, afectando al rendimiento del cluster.

Kafka resuelve este problema separando la velocidad de ingestión del almacenamiento final usando un **registro de confirmación distribuido secuencial (append-only commit log)**

De esta manera, los ficheros no generan ficheros individuales, en su lugar se añaden secuencialemnte al final de los ficheros segmentados en cada partición del disco. 

Ademas, kafka actua como bufer de ingestión dináminco, esto permite que los consumidores puedan procesar alertas en tiempo real mientras un motor de micro-lotes agrupa y compacta los datos en un fichero antes de volcarlo al data lake.

### Claves y paralelismo

Si dentro de los parametros eliminaramos la clave, las lecturas de un mismo camión acabarían repetidas en particiones distintas, alterando el orden de lectura de la telemetria. Esto se debe a que kafka solo garantiza el orden de los datos si se encuentran en la misma partición. 

En caso de añadir una cuarta instancia a `grupo-alertas-frio`, los 3 consumidores recibirán 1 partición cada uno y la cuarta permanecerá en inactiva sin particiones asignadas. Esto es debido a que kafka solo puede asignar un consumidor dentro del mismo Consumer Group para evitar lecturas repetidas y mantener el orden de procesamiento.

### Puente hacia Apache Spark

Cuando un contenedor de Apache Spark Structured Streaming se conecte desde la misma red interna de Docker, no podrá alcanzar el broker a través de localhost:9092 (ya que localhost dentro del contenedor de Spark apunta al propio contenedor de Spark). Para que coexistan el acceso desde la máquina anfitriona y la comunicación interna entre contenedores, es necesario definir dos listeners para cada uno en el docker-compose.yml:

```environment:
  KAFKA_LISTENERS: PLAINTEXT_HOST://0.0.0.0:9092,PLAINTEXT_INTERNAL://0.0.0.0:29092,CONTROLLER://0.0.0.0:9093
  KAFKA_ADVERTISED_LISTENERS: PLAINTEXT_HOST://localhost:9092,PLAINTEXT_INTERNAL://kafka:29092
  KAFKA_LISTENER_SECURITY_PROTOCOL_MAP: CONTROLLER:PLAINTEXT,PLAINTEXT_HOST:PLAINTEXT,PLAINTEXT_INTERNAL:PLAINTEXT
  KAFKA_INTER_BROKER_LISTENER_NAME: PLAINTEXT_INTERNAL```