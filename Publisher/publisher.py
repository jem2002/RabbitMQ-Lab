"""
Publisher de mensajes para RabbitMQ.

Se conecta a un servidor RabbitMQ local y publica mensajes de pago
en formato JSON a través de un exchange de tipo direct.
"""

import json
import uuid
from datetime import datetime, timezone

import pika


# ── Configuración de conexión ──────────────────────────────────────────
RABBITMQ_HOST = "localhost"
RABBITMQ_PORT = 5672
RABBITMQ_USER = "guest"
RABBITMQ_PASS = "guest"

# ── Configuración del exchange y routing ───────────────────────────────
EXCHANGE_NAME = "microservices.events"
EXCHANGE_TYPE = "direct"
ROUTING_KEY = "payment.created"

# ── Cantidad de mensajes a publicar ───────────────────────────────────
TOTAL_MESSAGES = 100


def create_payment_message(index: int) -> dict:
    """Genera un mensaje de pago con datos únicos.

    Args:
        index: Número secuencial del mensaje (se usa para el paymentId).

    Returns:
        Diccionario con la estructura del evento de pago.
    """
    return {
        "eventType": "PaymentCreated",
        "paymentId": str(uuid.uuid4()),
        "status": "APPROVED",
        "createdAt": datetime.now(timezone.utc).isoformat(),
    }


def publish_messages() -> None:
    """Establece conexión con RabbitMQ, declara el exchange y publica mensajes."""

    credentials = pika.PlainCredentials(RABBITMQ_USER, RABBITMQ_PASS)
    connection_params = pika.ConnectionParameters(
        host=RABBITMQ_HOST,
        port=RABBITMQ_PORT,
        credentials=credentials,
    )

    connection = None

    try:
        # ── Conexión ──────────────────────────────────────────────
        print(f"Conectando a RabbitMQ en {RABBITMQ_HOST}:{RABBITMQ_PORT}...")
        connection = pika.BlockingConnection(connection_params)
        channel = connection.channel()
        print("Conexión establecida correctamente.\n")

        # ── Declarar exchange ─────────────────────────────────────
        channel.exchange_declare(
            exchange=EXCHANGE_NAME,
            exchange_type=EXCHANGE_TYPE,
            durable=True,
        )
        print(f"Exchange '{EXCHANGE_NAME}' ({EXCHANGE_TYPE}, durable) declarado.\n")

        # ── Publicar mensajes ─────────────────────────────────────
        for i in range(1, TOTAL_MESSAGES + 1):
            message = create_payment_message(i)
            body = json.dumps(message, ensure_ascii=False)

            channel.basic_publish(
                exchange=EXCHANGE_NAME,
                routing_key=ROUTING_KEY,
                body=body,
                properties=pika.BasicProperties(
                    content_type="application/json",
                    delivery_mode=2,  # Mensaje persistente
                ),
            )

            print(
                f"[✓] Mensaje {i}/{TOTAL_MESSAGES} enviado  |  "
                f"paymentId={message['paymentId']}  |  "
                f"routingKey={ROUTING_KEY}"
            )

        print(f"\n{'='*60}")
        print(f"  Se publicaron {TOTAL_MESSAGES} mensajes exitosamente.")
        print(f"{'='*60}")

    except pika.exceptions.AMQPConnectionError as e:
        print(f"\n[ERROR] No se pudo conectar a RabbitMQ: {e}")
        print("Verifica que el servidor esté corriendo en "
              f"{RABBITMQ_HOST}:{RABBITMQ_PORT}.")

    except pika.exceptions.AMQPChannelError as e:
        print(f"\n[ERROR] Error en el canal de RabbitMQ: {e}")

    except pika.exceptions.AMQPError as e:
        print(f"\n[ERROR] Error general de AMQP: {e}")

    except Exception as e:
        print(f"\n[ERROR] Error inesperado: {e}")

    finally:
        if connection and not connection.is_closed:
            connection.close()
            print("\nConexión cerrada.")


if __name__ == "__main__":
    publish_messages()
