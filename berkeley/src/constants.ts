// Puerto donde el proceso maestro (coordinador) escuchará conexiones de los nodos
export const MASTER_PORT = 8000;

// Dirección del host (localhost en este caso)
export const MASTER_HOST = "127.0.0.1";

// Cada cuántos milisegundos el maestro inicia una nueva ronda de sincronización
export const POLL_INTERVAL_MS = 8000;

// Tiempo máximo que el maestro esperará la respuesta de cada nodo antes de continuar
export const REQUEST_TIMEOUT_MS = 3000;
