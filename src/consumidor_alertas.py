import json
import os
from datetime import datetime
from kafka import KafkaConsumer

TOPIC = "telemetria-frio"
GROUP_ID = "grupo-alertas-frio"
LOG_PATH = os.path.join("evidencias", "alertas_detectadas.log")

# Aseguramos que exista la carpeta evidencias/
os.makedirs("evidencias", exist_ok=True)

# Suscripción al Topic con confirmación manual de offsets
consumer = KafkaConsumer(
    TOPIC,
    bootstrap_servers="localhost:9092",
    group_id=GROUP_ID,
    auto_offset_reset="earliest",
    enable_auto_commit=False,
    key_deserializer=lambda k: k.decode("utf-8") if k else None,
    value_deserializer=lambda v: json.loads(v.decode("utf-8"))
)

print(f"Consumidor iniciado (PID: {os.getpid()}) en el grupo '{GROUP_ID}'. Esperando mensajes...\n")

try:
    for mensaje in consumer:
        particion = mensaje.partition
        offset = mensaje.offset
        clave = mensaje.key
        datos = mensaje.value
        temp_c = datos.get("temp_c")

        # Imprimir por consola partición, offset, clave y temperatura
        print(
            f"[Partición: {particion} | Offset: {offset:>3}] "
            f"Vehículo: {clave} | Temp: {temp_c:>5.1f} °C"
        )

        # Detección de anomalia
        if temp_c is not None and temp_c > -18.0:
            alerta_msg = (
                f"ALERTA FRÍO | Partición: {particion} | Offset: {offset} | "
                f"Datos: {json.dumps(datos, ensure_ascii=False)}"
            )
            print(f"  >>>  {alerta_msg} <<<")

            # Apertura en modo append y flush() inmediato antes del commit
            with open(LOG_PATH, mode="a", encoding="utf-8") as f:
                f.write(alerta_msg + "\n")
                f.flush()

        consumer.commit()

except KeyboardInterrupt:
    print(f"\n[!] Consumidor (PID: {os.getpid()}) detenido manualmente por el usuario (Ctrl+C).")
finally:
    consumer.close()
    print("Conexión del consumidor cerrada correctamente.")