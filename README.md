# RabbitMQ Lab — Publisher / Consumer

Laboratorio de mensajería asíncrona con **RabbitMQ** usando un **Publisher en Python** (`pika`) y un **Consumer en Node.js** (`amqplib`).

---

## Arquitectura

```
Publisher (Python)  ──►  Exchange (microservices.events)  ──►  Cola (payment.created.queue)  ──►  Consumer (Node.js)
                                tipo: direct
                            routing key: payment.created
```

---

## Prerrequisitos

| Componente | Versión mínima |
|------------|---------------|
| Python     | 3.10+         |
| Node.js    | 18+           |
| Docker     | 24+           |

---

## Levantar RabbitMQ con Docker

```bash
docker run -d --hostname rabbit-host --name rabbitmq-lab -p 5672:5672 -p 15672:15672 rabbitmq:4-management
```

| Servicio            | URL                          | Credenciales     |
|---------------------|------------------------------|------------------|
| AMQP (aplicaciones) | `localhost:5672`             | `guest` / `guest` |
| Panel de gestión    | http://localhost:15672        | `guest` / `guest` |

> Espera unos segundos a que el contenedor termine de iniciar antes de ejecutar el publisher o el consumer.

---

## Publisher (Python)

### Instalación

```bash
# Ubicarse en la carpeta del publisher
cd Publisher

# Crear un entorno virtual (recomendado)
python -m venv venv

# Activar el entorno virtual
# En Windows:
venv\Scripts\activate
# En macOS / Linux:
source venv/bin/activate

# Instalar dependencias
pip install -r requirements.txt
```

### Ejecución

```bash
python publisher.py
```

### Salida esperada

```
Conectando a RabbitMQ en localhost:5672...
Conexión establecida correctamente.

Exchange 'microservices.events' (direct, durable) declarado.

[✓] Mensaje 1/5 enviado  |  paymentId=<uuid>  |  routingKey=payment.created
[✓] Mensaje 2/5 enviado  |  paymentId=<uuid>  |  routingKey=payment.created
[✓] Mensaje 3/5 enviado  |  paymentId=<uuid>  |  routingKey=payment.created
[✓] Mensaje 4/5 enviado  |  paymentId=<uuid>  |  routingKey=payment.created
[✓] Mensaje 5/5 enviado  |  paymentId=<uuid>  |  routingKey=payment.created

============================================================
  Se publicaron 5 mensajes exitosamente.
============================================================

Conexión cerrada.
```

### Estructura del mensaje JSON

```json
{
  "eventType": "PaymentCreated",
  "paymentId": "f47ac10b-58cc-4372-a567-0e02b2c3d479",
  "status": "APPROVED",
  "createdAt": "2026-04-24T21:21:56.123456+00:00"
}
```

---

## Consumer (Node.js)

### Instalación

```bash
# Ubicarse en la carpeta del consumer
cd Consumer

# Instalar dependencias
npm install
```

### Ejecución

```bash
npm start
# o directamente:
node consumer.js
```

### Salida esperada

```
Conectando a RabbitMQ en localhost:5672...
Conexión establecida correctamente.

Exchange 'microservices.events' (direct, durable) declarado.
Cola 'payment.created.queue' (durable) declarada.
Cola vinculada al exchange con routing key 'payment.created'.

[*] Esperando mensajes. Presiona CTRL+C para salir.

────────────────────────────────────────────────────────────
[✓] Mensaje recibido:
    eventType  : PaymentCreated
    paymentId  : f47ac10b-58cc-4372-a567-0e02b2c3d479
    status     : APPROVED
    createdAt  : 2026-04-24T21:21:56.123456+00:00
────────────────────────────────────────────────────────────
[ACK] Mensaje procesado y eliminado de la cola.
```

> El consumer queda a la escucha de forma continua. Presiona `CTRL+C` para detenerlo.

---

## Flujo de prueba completo

1. Levantar RabbitMQ con Docker (ver sección anterior).
2. En una terminal, iniciar el **Consumer**:
   ```bash
   cd Consumer && npm install && npm start
   ```
3. En otra terminal, ejecutar el **Publisher**:
   ```bash
   cd Publisher && pip install -r requirements.txt && python publisher.py
   ```
4. Observar cómo el consumer recibe, procesa y confirma (ACK) los 5 mensajes.

---

## Configuración

Las constantes de conexión se encuentran al inicio de cada script:

| Variable         | Valor por defecto          | Archivo          |
|------------------|----------------------------|------------------|
| `RABBITMQ_HOST`  | `localhost`                | `publisher.py`   |
| `RABBITMQ_PORT`  | `5672`                     | `publisher.py`   |
| `RABBITMQ_USER`  | `guest`                    | ambos            |
| `RABBITMQ_PASS`  | `guest`                    | ambos            |
| `EXCHANGE_NAME`  | `microservices.events`     | ambos            |
| `EXCHANGE_TYPE`  | `direct`                   | ambos            |
| `ROUTING_KEY`    | `payment.created`          | ambos            |
| `QUEUE_NAME`     | `payment.created.queue`    | `consumer.js`    |
| `TOTAL_MESSAGES` | `5`                        | `publisher.py`   |
