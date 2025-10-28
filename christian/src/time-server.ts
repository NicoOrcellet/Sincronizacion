import * as net from "net";
import yargs from "yargs/yargs";
import { hideBin } from "yargs/helpers";

/**
 * Servidor de tiempo simple para el algoritmo de Christian.
 *
 * Descripción general:
 *  - Escucha conexiones TCP.
 *  - Cuando recibe un mensaje JSON del tipo { type: "TIME_REQUEST" },
 *    responde con la hora actual del servidor.
 *  - Opcionalmente puede simular retardo (delay) para imitar latencia de red.
 *
 * Formato de mensajes:
 *  - Solicitud del cliente: { type: "TIME_REQUEST", id?: number }
 *  - Respuesta del servidor: { type: "TIME_RESPONSE", serverTime: number, id?: number }
 */

const argv = yargs(hideBin(process.argv))
  .option("port", { type: "number", default: 9000, describe: "Puerto del servidor" })
  .option("delay", { type: "number", default: 0, describe: "Retardo artificial en ms antes de responder" })
  .parseSync();

const PORT = argv.port!;
const ARTIFICIAL_DELAY = argv.delay!;

// Se crea un servidor TCP
const server = net.createServer((socket) => {
  socket.setEncoding("utf8"); // asegura que los datos lleguen como texto

  // Cuando el servidor recibe datos de un cliente
  socket.on("data", async (data) => {
    const text = data.toString(); // fuerza la conversión a string (por si llega como Buffer)

    // Separa posibles múltiples mensajes por salto de línea
    for (const raw of text.split("\n").map((s: string) => s.trim()).filter(Boolean)) {
      try {
        const msg = JSON.parse(raw);
        if (msg && msg.type === "TIME_REQUEST") {
          // Si el mensaje es del tipo esperado, responde con la hora del servidor
          setTimeout(() => {
            const response = {
              type: "TIME_RESPONSE",
              serverTime: Date.now(), // tiempo actual del servidor
              id: msg.id, // opcional: reenviamos el id si vino en el mensaje
            };
            socket.write(JSON.stringify(response) + "\n");
          }, ARTIFICIAL_DELAY); // se puede simular un retardo de red
        } else {
          // Si el mensaje no es reconocido, se ignora
        }
      } catch (err) {
        // Si hubo un error al parsear el JSON, se ignora (entrada corrupta o incompleta)
      }
    }
  });

  socket.on("error", (err) => {
    console.error("Error en el socket:", err.message);
  });
});

// El servidor se pone a escuchar en el puerto indicado
server.listen(PORT, () => {
  console.log(`Servidor de tiempo escuchando en puerto ${PORT}. Retardo artificial = ${ARTIFICIAL_DELAY}ms`);
});
