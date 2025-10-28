import * as net from "net";
import yargs from "yargs/yargs";
import { hideBin } from "yargs/helpers";

/*
  Cliente que implementa el algoritmo de sincronización de Christian.
 
  Descripción general:
    - Este cliente simula un reloj local (que puede tener desviación y deriva).
     - Se conecta periódicamente al servidor de tiempo.
    - Mide el RTT (Round Trip Time) y estima la hora del servidor.
    - Ajusta su reloj local usando el promedio de ida/vuelta y un suavizado.
 
  Parámetros principales:
    - offset: diferencia actual entre el reloj local y el real
    - drift: deriva del reloj (ms por segundo, positivo = corre más rápido)
 
  En cada ciclo de sincronización:
    1) Registra t0 (tiempo local antes de enviar)
    2) Envía TIME_REQUEST al servidor
    3) Recibe TIME_RESPONSE (serverTime)
    4) Registra t1 (tiempo local al recibir)
    5) Calcula RTT = t1 - t0
    6) Estima hora real del servidor = serverTime + RTT/2
    7) Calcula el offset = adjusted_time - t1
    8) Ajusta el reloj local con suavizado
*/

const argv = yargs(hideBin(process.argv))
  .option("id", { type: "number", demandOption: true, describe: "Identificador del cliente" })
  .option("host", { type: "string", default: "127.0.0.1", describe: "Host o IP del servidor" })
  .option("port", { type: "number", default: 9000, describe: "Puerto del servidor" })
  .option("interval", { type: "number", default: 5000, describe: "Intervalo entre sincronizaciones (ms)" })
  .option("drift", { type: "number", default: 0, describe: "Deriva del reloj en ms/seg (positivo = corre más rápido)" })
  .option("alpha", { type: "number", default: 0.6, describe: "Factor de suavizado (0..1)" })
  .parseSync();

const ID = argv.id!;
const HOST = argv.host!;
const PORT = argv.port!;
const SYNC_INTERVAL = argv.interval!;
const DRIFT = argv.drift!;
const ALPHA = Math.max(0, Math.min(1, argv.alpha!));

/*
  Clase que representa un reloj local simulado.
    - Usa Date.now() como base.
    - Aplica un offset (ajuste) y un drift (deriva con el tiempo).
*/
class LocalClock {
  private offsetMs: number; // diferencia en ms entre reloj local y real
  private startWall = Date.now(); // referencia inicial
  private drift = DRIFT; // deriva en ms/segundo

  constructor(initialOffset = 0) {
    this.offsetMs = initialOffset;
  }

  // Devuelve el tiempo "local" actual (simulado)
  now(): number {
    const wall = Date.now();
    const elapsedSec = (wall - this.startWall) / 1000; // segundos transcurridos
    const driftMs = this.drift * elapsedSec; // deriva acumulada
    return wall + this.offsetMs + driftMs;
  }

  getOffset() { return this.offsetMs; }
  setOffset(newOffset: number) { this.offsetMs = newOffset; }

  /** Aplica un ajuste suavizado al offset, usando un promedio ponderado */
  applySmoothedOffset(desiredOffset: number, alpha: number) {
    this.offsetMs = this.offsetMs * (1 - alpha) + desiredOffset * alpha;
  }
}

// Reloj local con una desviación inicial aleatoria entre -1000 y +1000 ms
const clock = new LocalClock((Math.random() - 0.5) * 2000);

/*
  Realiza una sincronización con el servidor una sola vez.
  Devuelve una Promesa con los resultados: RTT, hora del servidor y hora ajustada.
*/
function syncOnce(): Promise<{ rtt: number, serverTime: number, adjustedTime: number }> {
  return new Promise((resolve, reject) => {
    const sock = new net.Socket();
    sock.setEncoding("utf8");

    let t0 = clock.now(); // tiempo de envío (local)
    const request = { type: "TIME_REQUEST", id: ID };
    const msg = JSON.stringify(request) + "\n";

    // Conexión al servidor
    sock.connect(PORT, HOST, () => {
      t0 = clock.now(); // registramos el tiempo justo antes de enviar
      sock.write(msg);
    });

    let received = false; // evita procesar múltiples respuestas

    sock.on("data", async (data) => {
      const text = data.toString();
      for (const raw of text.split("\n").map((s: string) => s.trim()).filter(Boolean)) {
        try {
          const response = JSON.parse(raw);
          if (response && response.type === "TIME_RESPONSE") {
            if (received) continue;
            received = true;

            const t1 = clock.now(); // tiempo local al recibir
            const rtt = t1 - t0; // RTT (ida y vuelta)
            const serverTime = response.serverTime as number;
            const adjustedTime = serverTime + rtt / 2; // hora estimada real
            sock.end();
            resolve({ rtt, serverTime, adjustedTime });
          }
        } catch (err) {
          // ignoramos errores de parseo
        }
      }
    });

    sock.on("error", (err) => {
      reject(err);
    });

    // Si el servidor no responde en 5 segundos, abortamos
    setTimeout(() => {
      if (!received) {
        try { sock.destroy(); } catch {}
        reject(new Error("timeout"));
      }
    }, 5000);
  });
}

/*
  Bucle periódico que repite la sincronización cada cierto intervalo.
  En cada iteración:
    - Llama a syncOnce()
    - Calcula el offset deseado
    - Aplica suavizado con alpha
    - Muestra por consola los resultados
*/
async function periodicSync() {
  console.log(`Cliente ${ID} iniciado. offset inicial=${clock.getOffset().toFixed(1)}ms drift=${DRIFT}ms/s alpha=${ALPHA}`);
  setInterval(async () => {
    try {
      const before = clock.now();
      const res = await syncOnce();
      const after = clock.now();

      // Momento de recepción (según reloj local)
      const t1 = after;

      // Offset deseado = hora ajustada (servidor) - hora local
      const desiredOffset = res.adjustedTime - t1;

      // Aplicamos suavizado para evitar saltos bruscos
      clock.applySmoothedOffset(desiredOffset, ALPHA);

      // Mostrar resultados en consola
      console.log(
        `[Client ${ID}] RTT=${res.rtt.toFixed(1)}ms ` +
        `serverTime=${new Date(res.serverTime).toISOString()} ` +
        `adjustedTime=${new Date(res.adjustedTime).toISOString()} ` +
        `desiredOffset=${desiredOffset.toFixed(1)}ms ` +
        `newOffset=${clock.getOffset().toFixed(1)}ms ` +
        `localTime=${new Date(clock.now()).toISOString()}`
      );
    } catch (err) {
      console.warn(`[Client ${ID}] Error de sincronización: ${(err as Error).message}`);
    }
  }, SYNC_INTERVAL);
}

// Inicia el proceso de sincronización periódica
periodicSync();
