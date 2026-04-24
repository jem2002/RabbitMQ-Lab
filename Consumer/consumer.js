/**
 * Consumer de mensajes para RabbitMQ.
 *
 * Se conecta a un servidor RabbitMQ local, declara la cola y el binding
 * al exchange, y queda a la escucha de mensajes de pago en formato JSON.
 */

const amqplib = require("amqplib");

// ── Configuración de conexión ─────────────────────────────────────────
const RABBITMQ_URL = "amqp://guest:guest@localhost:5672";

// ── Configuración del exchange, cola y routing ────────────────────────
const EXCHANGE_NAME = "microservices.events";
const EXCHANGE_TYPE = "direct";
const QUEUE_NAME = "payment.created.queue";
const ROUTING_KEY = "payment.created";

/**
 * Inicia el consumidor: conecta a RabbitMQ, declara exchange y cola,
 * realiza el binding y comienza a escuchar mensajes.
 */
async function startConsumer() {
  let connection;

  try {
    // ── Conexión ────────────────────────────────────────────────
    console.log("Conectando a RabbitMQ en localhost:5672...");
    connection = await amqplib.connect(RABBITMQ_URL);
    console.log("Conexión establecida correctamente.\n");

    // Manejar errores y cierre inesperado de la conexión
    connection.on("error", (err) => {
      console.error("[ERROR] Error en la conexión:", err.message);
    });

    connection.on("close", () => {
      console.log("[INFO] Conexión cerrada. Finalizando proceso.");
      process.exit(0);
    });

    // ── Canal ───────────────────────────────────────────────────
    const channel = await connection.createChannel();

    channel.on("error", (err) => {
      console.error("[ERROR] Error en el canal:", err.message);
    });

    // ── Declarar exchange ───────────────────────────────────────
    await channel.assertExchange(EXCHANGE_NAME, EXCHANGE_TYPE, {
      durable: true,
    });
    console.log(
      `Exchange '${EXCHANGE_NAME}' (${EXCHANGE_TYPE}, durable) declarado.`
    );

    // ── Declarar cola ───────────────────────────────────────────
    await channel.assertQueue(QUEUE_NAME, {
      durable: true,
    });
    console.log(`Cola '${QUEUE_NAME}' (durable) declarada.`);

    // ── Binding ─────────────────────────────────────────────────
    await channel.bindQueue(QUEUE_NAME, EXCHANGE_NAME, ROUTING_KEY);
    console.log(
      `Cola vinculada al exchange con routing key '${ROUTING_KEY}'.\n`
    );

    // ── Consumir mensajes ───────────────────────────────────────
    console.log("[*] Esperando mensajes. Presiona CTRL+C para salir.\n");

    channel.consume(
      QUEUE_NAME,
      (msg) => {
        if (!msg) return;

        try {
          const content = msg.content.toString();
          const payment = JSON.parse(content);

          console.log("─".repeat(60));
          console.log("[✓] Mensaje recibido:");
          console.log(`    eventType  : ${payment.eventType}`);
          console.log(`    paymentId  : ${payment.paymentId}`);
          console.log(`    status     : ${payment.status}`);
          console.log(`    createdAt  : ${payment.createdAt}`);
          console.log("─".repeat(60));

          // Confirmar procesamiento exitoso (ack)
          channel.ack(msg);
          console.log("[ACK] Mensaje procesado y eliminado de la cola.\n");
        } catch (parseError) {
          console.error(
            "[ERROR] No se pudo parsear el mensaje:",
            parseError.message
          );
          // Rechazar sin re-encolar para evitar loops infinitos
          channel.nack(msg, false, false);
        }
      },
      { noAck: false }
    );
  } catch (error) {
    console.error(`\n[ERROR] No se pudo iniciar el consumidor: ${error.message}`);
    console.error(
      "Verifica que RabbitMQ esté corriendo en localhost:5672."
    );
    process.exit(1);
  }
}

// ── Cierre limpio con CTRL+C ──────────────────────────────────────────
process.on("SIGINT", () => {
  console.log("\n[INFO] Interrupción recibida. Cerrando consumidor...");
  process.exit(0);
});

// ── Iniciar ───────────────────────────────────────────────────────────
startConsumer();
