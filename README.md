# kafka-infra — Clúster Kafka de Pedidos360

Levanta **3 Zookeeper + 3 brokers Kafka** (`confluentinc/cp-kafka:7.5.0`) y, aparte, **Kafka UI**.
Lo usan `ms-pago` (tópico `payment-attempts`), `ms-analytics-recommendations` (tópico `user-events`) y
`orders-service` → `reportes-service` (tópico `order-events`, retención 7 días, grupo `reports-group`).

| Archivo | Para qué sirve |
|---|---|
| `docker-compose.kafka.yml` | Zookeeper ×3 + brokers ×3, red `kafka-net`, volúmenes |
| `docker-compose.kafka-ui.yml` | Panel web Kafka UI (puerto 8080) |
| `create-topics.sh` | Crea los 3 tópicos (idempotente) |
| `.env.example` | Plantilla con `KAFKA_PUBLIC_HOST` |

---

## Conceptos explicados simple

Imagina **Kafka como el correo central de una ciudad**.

### ¿Qué hace un broker?
Un **broker** es una **sucursal de correo**: recibe cartas (mensajes), las guarda en casilleros y las
entrega a quien las pida. Tenemos 3 sucursales (`kafka1`, `kafka2`, `kafka3`) que trabajan como un solo
servicio. Los productores (ej. `ms-pago`) dejan cartas; los consumidores las retiran a su ritmo.
A diferencia de una cola clásica, **la carta no se borra al leerla**: queda guardada el tiempo de retención
(7 días para pagos, 1 día para eventos de usuario).

### ¿Qué hace Zookeeper?
Zookeeper es la **oficina administrativa** del correo. No toca las cartas: lleva el registro de qué
sucursales están abiertas, quién es el jefe de cada casillero y la configuración de los tópicos.
Son 3 para que decidan **por mayoría**: si uno se cae, los otros 2 siguen siendo mayoría (2 de 3) y la
administración funciona. Con 2 caídos, ya no hay mayoría y el clúster se detiene para no tomar decisiones
contradictorias.

### ¿Qué es un tópico, una partición y una réplica?
- **Tópico** = un tipo de correspondencia (ej. `payment-attempts`).
- **Partición** = el tópico se divide en **3 filas de casilleros**. Así 3 consumidores pueden leer en
  paralelo, uno por fila. Dentro de una fila, el orden se respeta (mensajes con la misma clave van a la
  misma partición, por eso los pagos de un mismo usuario llegan en orden).
- **Réplica** = **fotocopias** de cada fila guardadas en sucursales distintas. Con factor de replicación 3,
  cada partición existe en los 3 brokers. Una copia es el **líder** (atiende lecturas y escrituras) y las
  otras son **seguidoras** que se mantienen al día. Las que están al día forman el **ISR** (*in-sync replicas*).

### ¿Qué pasa si se cae un broker?
1. Zookeeper nota que la sucursal cerró.
2. Para cada partición cuyo líder estaba ahí, se **elige como nuevo líder** a una seguidora que esté al día.
3. Los productores y consumidores se reconectan solos al nuevo líder. No se pierde nada, porque las
   copias estaban sincronizadas.

**¿Por qué sigue escribiendo con `min.insync.replicas=2`?**
Los productores usan `acks=all`: una carta se da por recibida solo cuando **todas las réplicas al día**
la tienen, y se exige que sean **al menos 2**.
- 3 brokers vivos → ISR = 3 ≥ 2 → escribe ✅
- 1 broker caído → ISR = 2 ≥ 2 → **sigue escribiendo** ✅ (y cada mensaje queda en 2 lugares)
- 2 brokers caídos → ISR = 1 < 2 → **rechaza escrituras** (`NotEnoughReplicas`) ❌, porque guardar en una
  sola copia sería arriesgarse a perder datos. Las lecturas siguen funcionando.

Es el equilibrio entre **disponibilidad** (aguanta 1 caída) y **durabilidad** (nunca una sola copia).

> Nota honesta para la presentación: aquí los 3 brokers corren en **una sola EC2**. Esto demuestra la
> replicación y el failover a nivel de contenedor, pero si se cae la máquina entera se cae todo. En
> producción real cada broker iría en un servidor (o zona de disponibilidad) distinto.

### ¿Por qué dos listeners?
- **INTERNAL** (`kafkaN:29092`): para conversar dentro de la red Docker `kafka-net` (brokers entre sí,
  Kafka UI, el script). No se expone a internet.
- **EXTERNAL** (`KAFKA_PUBLIC_HOST:9092/9093/9094`): para los microservicios que corren en otro servidor.
  Kafka le responde al cliente "para hablar conmigo, usa esta dirección", por eso debe ser la IP/DNS pública.

---

## Cómo levantarlo (en el servidor de Kafka)

```bash
cd kafka-infra
cp .env.example .env          # edita KAFKA_PUBLIC_HOST con la IP/DNS pública de la EC2

# 1) Clúster (Zookeeper arranca primero; los brokers esperan a que estén sanos)
docker compose -f docker-compose.kafka.yml --env-file .env up -d
docker compose -f docker-compose.kafka.yml ps     # esperar que todos digan "healthy"

# 2) Tópicos (espera solo a los 3 brokers; se puede correr varias veces)
chmod +x create-topics.sh
./create-topics.sh

# 3) Kafka UI
docker compose -f docker-compose.kafka-ui.yml up -d
```

Bajar todo (los datos se conservan en los volúmenes):
```bash
docker compose -f docker-compose.kafka-ui.yml down
docker compose -f docker-compose.kafka.yml down        # agrega -v para borrar también los datos
```

En los microservicios:
```
KAFKA_BOOTSTRAP_SERVERS=<KAFKA_PUBLIC_HOST>:9092,<KAFKA_PUBLIC_HOST>:9093,<KAFKA_PUBLIC_HOST>:9094
```

## Verificar con Kafka UI

Abre `http://<KAFKA_PUBLIC_HOST>:8080`:
1. **Brokers** → deben aparecer 3 (IDs 1, 2, 3).
2. **Topics** → solo `payment-attempts`, `user-events` y `order-events`, cada uno con 3 particiones y replication factor 3.
   Entra a uno → pestaña **Settings** para ver `retention.ms` y `min.insync.replicas=2`.
3. **Messages** → mensajes publicados por los microservicios.
4. **Consumers** → grupos de consumidores y su *lag* (cuánto les falta por leer).

**Prueba de caída de un broker** (para la demo):
```bash
docker stop kafka2
docker exec kafka1 kafka-topics --bootstrap-server kafka1:29092 --describe --topic payment-attempts
# Se ve el nuevo líder y el ISR con 2 réplicas; los servicios siguen publicando.
docker start kafka2   # vuelve, se pone al día y reaparece en el ISR
```

## Variables de entorno

| Variable | Ejemplo | Descripción |
|---|---|---|
| `KAFKA_PUBLIC_HOST` | `ec2-1-2-3-4.compute-1.amazonaws.com` | Host que los brokers anuncian a clientes externos (obligatoria) |

## Requisitos y seguridad
- **RAM:** mínimo **4 GB** (ej. `t3.medium`); 8 GB es lo cómodo. No usar la EC2 de 1 GB de los otros servicios.
- **Security Group:**
  - `9092-9094`: solo desde la IP del servidor de microservicios.
  - `8080` (Kafka UI): **solo desde tu IP**. Kafka UI **no tiene autenticación**.
  - `2181` y `29092` no se publican (solo viven dentro de `kafka-net`).
