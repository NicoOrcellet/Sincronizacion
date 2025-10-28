import net from "net";
import { MASTER_PORT, POLL_INTERVAL_MS, REQUEST_TIMEOUT_MS } from "./constants";
import { encode, tryParseLines, Message } from "./protocol";

// Estructura para representar a un cliente (nodo) conectado
type Client = {
  id: string;        // identificador único del nodo (ej: "node-1")
  socket: net.Socket; // conexión TCP abierta con el nodo
  buffer: string;    // datos recibidos parcialmente (para mensajes JSON)
  lastSeen: number;  // última vez que se recibió algo del nodo
};

// Lista de clientes conectados
const clients = new Map<number, Client>();
let nextId = 1;

// Offset interno del reloj del maestro (simulado)
// En un sistema real, el maestro usaría su reloj físico del sistema
let masterOffset = 0;

// Función que devuelve el tiempo actual del maestro (Date.now + offset)
function masterNow(): number {
  return Date.now() + masterOffset;
}

// Servidor TCP
const server = net.createServer((socket) => {
  // Cada nueva conexión se registra como un nuevo cliente
  const myId = nextId++;
  const client: Client = { id: `node-${myId}`, socket, buffer: "", lastSeen: Date.now() };
  clients.set(myId, client);
  console.log(`[master] nueva conexión: ${client.id} desde ${socket.remoteAddress}:${socket.remotePort}`);

  // Evento: cuando llega información desde el nodo
  socket.on("data", (chunk) => {
    // Acumulamos los datos recibidos
    client.buffer += chunk.toString();
    // Intentamos extraer mensajes JSON completos
    const { msgs, rest } = tryParseLines(client.buffer);
    client.buffer = rest;
    // Procesamos cada mensaje
    for (const m of msgs) handleMessageFromClient(client, m);
  });

  // Evento: cuando un cliente se desconecta
  socket.on("close", () => {
    console.log(`[master] cliente desconectado: ${client.id}`);
    clients.delete(myId);
  });

  // Evento: si ocurre un error en la conexión
  socket.on("error", (err) => {
    console.log(`[master] socket error ${client.id}: ${err.message}`);
    clients.delete(myId);
  });

  // Se envía un mensaje inicial al nodo para identificarlo (opcional)
  socket.write(encode({ type: "IDENTIFY", id: client.id }));
});

// Inicia el servidor en el puerto definido
server.listen(MASTER_PORT, () => {
  console.log(`[master] escuchando en puerto ${MASTER_PORT}`);
  startPolling(); // comienza el ciclo de sincronización periódica
});

// Maneja los mensajes entrantes básicos (no la parte central del algoritmo)
function handleMessageFromClient(client: Client, msg: Message) {
  client.lastSeen = Date.now(); // actualiza última actividad
  if (msg.type === "TIME_RESPONSE") {
    // Las respuestas TIME_RESPONSE se manejan más adelante (en pollRound)
  } else if (msg.type === "PING") {
    // Ping ignorado (podría usarse para verificar latencia o conexión)
  } else {
    // Otros tipos de mensaje (no usados en esta versión)
  }
}

// Ciclo principal de sincronización
async function startPolling() {
  // El maestro ejecuta rondas de sincronización continuamente
  while (true) {
    await sleep(POLL_INTERVAL_MS);
    if (clients.size === 0) {
      console.log("[master] sin clientes conectados — esperando...");
      continue;
    }
    try {
      await pollRound(); // realiza una ronda completa del algoritmo de Berkeley
    } catch (e) {
      console.error("[master] error en ronda:", e);
    }
  }
}

// Ronda de sincronización
async function pollRound() {
  console.log("\n[master] Iniciando nueva ronda de sincronización — clientes:", clients.size);
  const t0 = Date.now(); // marca de tiempo al inicio de la ronda

  // Guardamos las respuestas de cada nodo con su tiempo y RTT
  const responses = new Map<string, { nodeTime: number; rtt: number }>();

  // Promesas que se completan cuando cada nodo responde
  const waits: Promise<void>[] = [];

  let idx = 0;
  for (const [k, client] of clients.entries()) {
    idx++;
    const reqT0 = Date.now(); // hora en que se envía la solicitud a este nodo

    // Creamos una promesa que se resuelve cuando el nodo responde
    const p = new Promise<void>((resolve) => {
      const onData = (chunk: Buffer) => {
        client.buffer += chunk.toString();
        const { msgs, rest } = tryParseLines(client.buffer);
        client.buffer = rest;
        for (const m of msgs) {
          // Si el mensaje es una respuesta válida al request de este nodo
          if (m.type === "TIME_RESPONSE" && m.t0 === reqT0) {
            const tReceive = Date.now();     // tiempo cuando se recibió la respuesta
            const rtt = tReceive - reqT0;    // tiempo de ida y vuelta
            responses.set(client.id, { nodeTime: m.nodeTime, rtt });
            // Dejamos de escuchar más datos (ya obtuvimos lo necesario)
            client.socket.removeListener("data", onData);
            resolve();
            return;
          }
        }
      };
      client.socket.on("data", onData);

      // Si pasa demasiado tiempo sin respuesta, resolvemos igualmente
      setTimeout(() => {
        client.socket.removeListener("data", onData);
        resolve();
      }, REQUEST_TIMEOUT_MS);
    });

    waits.push(p);

    // Se envía el pedido de tiempo al nodo (con su t0)
    client.socket.write(encode({ type: "TIME_REQUEST", t0: reqT0 }));
  }

  // También incluimos el tiempo del maestro como parte de los relojes
  const masterTime = masterNow();

  // Esperamos todas las respuestas o el timeout máximo
  await Promise.race([Promise.all(waits), sleep(REQUEST_TIMEOUT_MS + 50)]);

  // Calculamos tiempos estimados ajustando RTT/2 (estimación de un solo trayecto)
  const estimatedTimes: { id: string; estTime: number }[] = [];
  estimatedTimes.push({ id: "master", estTime: masterTime });

  for (const [id, r] of responses.entries()) {
    const est = r.nodeTime + r.rtt / 2;
    estimatedTimes.push({ id, estTime: est });
  }

  console.log("[master] tiempos estimados:", estimatedTimes);

  // Calculamos el promedio de los tiempos (el tiempo de referencia compartido)
  const sum = estimatedTimes.reduce((s, e) => s + e.estTime, 0);
  const avg = sum / estimatedTimes.length;

  console.log(`[master] promedio (avg) = ${new Date(avg).toISOString()} (ms: ${avg.toFixed(0)})`);

  // Calculamos cuánto debe ajustar cada reloj (delta = promedio - tiempo_estimado)
  const adjustments: { id: string; delta: number }[] = estimatedTimes.map((e) => ({
    id: e.id,
    delta: avg - e.estTime,
  }));

  // El maestro también ajusta su propio reloj (offset interno)
  const masterAdj = adjustments.find((a) => a.id === "master")!;
  masterOffset += masterAdj.delta;
  console.log(`[master] se ajusta masterOffset en ${masterAdj.delta.toFixed(1)} ms — nuevo masterNow: ${new Date(masterNow()).toISOString()}`);

  // Enviamos los ajustes calculados a cada nodo
  for (const adj of adjustments) {
    if (adj.id === "master") continue; // no se envía a sí mismo
    const clientEntry = Array.from(clients.values()).find((c) => c.id === adj.id);
    if (!clientEntry) continue;
    const msg: Message = { type: "ADJUST", delta: adj.delta, id: adj.id };
    clientEntry.socket.write(encode(msg));
  }

  console.log("[master] ronda finalizada.\n");
}

// Pequeña función auxiliar para "dormir" un tiempo dado
function sleep(ms: number) {
  return new Promise((res) => setTimeout(res, ms));
}
