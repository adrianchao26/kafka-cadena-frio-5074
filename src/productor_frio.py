import json
import random
import time
from datetime import datetime, timezone
from kafka import KafkaProducer

# Conexión al contenedor
producer = KafkaProducer(
    bootstrap_servers="localhost:9092",
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all"
)

TOPIC = "telemetria-frio"
VEHICULOS = ["CAM-01", "CAM-02", "CAM-03", "CAM-04"]
TOTAL_EVENTOS = 60

COORDENADAS_BASE = {
    "CAM-01": (37.3891, -5.9845),
    "CAM-02": (37.4021, -5.9712),
    "CAM-03": (37.3754, -5.9920),
    "CAM-04": (37.3965, -5.9580),
}

# Inyección controlada de anomalías
NUM_ANOMALIAS_OBJETIVO = 8
indices_anomalos = set(random.sample(range(TOTAL_EVENTOS), NUM_ANOMALIAS_OBJETIVO))
anomalias_emitidas = 0

print(f"Iniciando simulación de telemetría hacia el topic '{TOPIC}'...\n")

# Generación de logs
try:
    for i in range(TOTAL_EVENTOS):
        vehiculo = VEHICULOS[i % len(VEHICULOS)]
        lat_base, lon_base = COORDENADAS_BASE[vehiculo]

        #Genera la temperatura del camion 
        if i in indices_anomalos:
            temp_c = round(random.uniform(-17.5, -14.0), 1)
            anomalias_emitidas += 1
            marca_alerta = " [¡ANOMALÍA!]"
        else:
            temp_c = round(random.uniform(-22.0, -18.2), 1)
            marca_alerta = ""

        # Timestamp en formato ISO 8601 UTC (ej. 2026-11-26T18:15:00Z)
        timestamp_iso = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        # Estructura JSON
        evento = {
            "vehiculo": vehiculo,
            "temp_c": temp_c,
            "lat": round(lat_base + random.uniform(-0.005, 0.005), 4),
            "lon": round(lon_base + random.uniform(-0.005, 0.005), 4),
            "timestamp_iso": timestamp_iso
        }

        # Paso de clave "vehiculo" como calve (key)
        futuro = producer.send(TOPIC, key=vehiculo, value=evento)
        meta = futuro.get(timeout=10)

        # Trazabilidad en consola
        print(
            f"[{i+1:02d}/{TOTAL_EVENTOS}] Vehículo: {vehiculo} | "
            f"Temp: {temp_c:>5.1f} °C{marca_alerta:<13} | "
            f"Partición: {meta.partition} | Offset: {meta.offset}"
        )

        time.sleep(0.5)

finally:
    producer.flush()
    producer.close()
    print("\n--- RESUMEN DE EMISIÓN ---")
    print(f"Total eventos enviados: {TOTAL_EVENTOS}")
    print(f"Total anomalías emitidas (temp_c > -18.0 °C): {anomalias_emitidas}")