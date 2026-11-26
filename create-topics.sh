#!/usr/bin/env bash
# =====================================================================
# Pedidos360 - Crea los 3 únicos tópicos del proyecto.
#  - Espera a que los 3 brokers estén registrados.
#  - Es idempotente: si el tópico ya existe, no falla (--if-not-exists).
# Uso (en el servidor de Kafka):  ./create-topics.sh
# =====================================================================
set -euo pipefail

# Contenedor desde donde se ejecutan las herramientas de Kafka
CONTAINER="${KAFKA_CONTAINER:-kafka1}"
# Se usa el listener INTERNAL (red kafka-net)
BOOTSTRAP="kafka1:29092,kafka2:29092,kafka3:29092"
EXPECTED_BROKERS=3
MAX_INTENTOS=30
ESPERA_SEG=10

# Ejecuta una herramienta de Kafka dentro del contenedor con poca memoria
kafka_cmd() {
  docker exec -e KAFKA_HEAP_OPTS="-Xms32m -Xmx128m" "$CONTAINER" "$@"
}

echo ">> Esperando a que los $EXPECTED_BROKERS brokers estén listos..."
for ((i = 1; i <= MAX_INTENTOS; i++)); do
  # Cada broker vivo aparece como una línea "host:puerto (id: N rack: ...)"
  vivos=$(kafka_cmd kafka-broker-api-versions --bootstrap-server "$BOOTSTRAP" 2>/dev/null \
            | grep -c '(id:' || true)
  if [[ "$vivos" -ge "$EXPECTED_BROKERS" ]]; then
    echo ">> $vivos brokers listos."
    break
  fi
  if [[ "$i" -eq "$MAX_INTENTOS" ]]; then
    echo "!! Solo hay $vivos de $EXPECTED_BROKERS brokers tras $MAX_INTENTOS intentos. Abortando." >&2
    exit 1
  fi
  echo "   Intento $i/$MAX_INTENTOS: $vivos/$EXPECTED_BROKERS brokers. Reintentando en ${ESPERA_SEG}s..."
  sleep "$ESPERA_SEG"
done

# crear_topico <nombre> <retención en ms>
crear_topico() {
  local nombre="$1" retencion_ms="$2"
  echo ">> Creando tópico '$nombre' (si no existe)..."
  kafka_cmd kafka-topics --bootstrap-server "$BOOTSTRAP" \
    --create --if-not-exists \
    --topic "$nombre" \
    --partitions 3 \
    --replication-factor 3 \
    --config cleanup.policy=delete \
    --config retention.ms="$retencion_ms" \
    --config min.insync.replicas=2
}

crear_topico "payment-attempts" 604800000   # 7 días
crear_topico "user-events"      86400000    # 1 día
crear_topico "order-events"     604800000   # 7 días (historial de pedidos para reportes-service)

echo ">> Estado final de los tópicos:"
kafka_cmd kafka-topics --bootstrap-server "$BOOTSTRAP" --describe \
  --topic payment-attempts
kafka_cmd kafka-topics --bootstrap-server "$BOOTSTRAP" --describe \
  --topic user-events
kafka_cmd kafka-topics --bootstrap-server "$BOOTSTRAP" --describe \
  --topic order-events

echo ">> Listo."
