import net from "net";
import { MASTER_PORT, MASTER_HOST } from "./constants";
import { encode, tryParseLines, Message } from "./protocol";

// Offset inicial del reloj local (simulado con un valor aleatorio)
// Esto representa que cada computadora tiene un pequeño error de tiempo diferente.
let offsetMs = (Math.random() - 0.5) * 2000; // hasta ±1 segundo

// Función que devuelve el "tiempo actual" del nodo según su reloj interno
function now(): number {
  return Date.now() + offsetMs;
}

// Conexión TCP con el maestro
const socket = net.createConnection({ port: MASTER_PORT, host: MASTER_HOST }, () => {
  console.log("[node] conectado al master", MASTER_HOST, MASTER_PORT);
});

let buffer = "";

// Escuchamos mensajes del maestro
socket.on("data", (chunk) => {
  buffer += chunk.toString();
  const { msgs, rest } = tryParseLines(buffer);
  buffer = rest;
  for (const m of msgs) handleMessage(m);
});

// Eventos de desconexión o error
socket.on("close", () => {
  console.log("[node] desconectado del master");
});

socket.on("error", (err) => {
  console.error("[node] error:", err.message);
});

// Función para procesar los distintos tipos de mensaje del maestro
function handleMessage(msg: Message) {
  if (msg.type === "IDENTIFY") {
    // El maestro asigna un ID a cada nodo
    console.log("[node] id asignado por master:", msg.id);
    return;
  }

  if (msg.type === "TIME_REQUEST") {
    // El maestro pide el tiempo actual del nodo.
    // Respondemos con nuestro tiempo local simulado.
    const nodeTime = now();
    const resp: Message = { type: "TIME_RESPONSE", t0: msg.t0, nodeTime };
    socket.write(encode(resp));
    console.log(`[node] responded TIME_RESPONSE t0=${msg.t0} nodeTime=${new Date(nodeTime).toISOString()}`);
    return;
  }

  if (msg.type === "ADJUST") {
    // El maestro envía el ajuste que debemos aplicar a nuestro reloj.
    const delta = msg.delta;
    // Simulamos el ajuste sumando la corrección a nuestro offset local
    offsetMs += delta;
    console.log(`[node] received ADJUST delta=${delta.toFixed(1)} ms  -> nuevo offset=${offsetMs.toFixed(1)} ms  reloj ahora: ${new Date(now()).toISOString()}`);
    return;
  }

  if (msg.type === "PING") {
    // Este tipo de mensaje se podría usar para verificar conectividad
  }
}
