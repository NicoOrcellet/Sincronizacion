import * as net from "net";
import * as readline from "readline";

// Tipo de mensaje que se enviará entre procesos.
// Cada mensaje contiene:
// - from: ID del proceso que lo envía
// - type: tipo de mensaje ("START" o "DONE")
// - clock: valor del reloj lógico de Lamport
type Message = {
  from: number;
  type: "START" | "DONE";
  clock: number;
};

// Clase que representa un proceso en el sistema distribuido.
class Process {
  id: number; // ID del proceso (1, 2, 3 o 4)
  port: number; // Puerto donde el proceso escucha conexiones
  peers: { id: number; host: string; port: number }[]; // Lista de procesos con los que se comunica
  clock = 0; // Reloj lógico (Lamport clock)

  constructor(id: number, port: number, peers: { id: number; host: string; port: number }[]) {
    this.id = id;
    this.port = port;
    this.peers = peers;
  }

  // Incrementa el reloj lógico local
  incrementClock() {
    this.clock++;
  }

  // Ajusta el reloj lógico al recibir un mensaje de otro proceso
  // Se aplica la regla de Lamport: clock = max(local, recibido) + 1
  adjustClock(received: number) {
    this.clock = Math.max(this.clock, received) + 1;
  }

  // Envía un mensaje TCP a otro proceso
  sendMessage(toPort: number, message: Message) {
    const client = new net.Socket();
    client.connect(toPort, "127.0.0.1", () => {
      client.write(JSON.stringify(message)); // Envía el mensaje en formato JSON
      client.end(); // Cierra la conexión después de enviar
    });
    client.on("error", () => {}); // Ignora errores si el otro proceso aún no está disponible
  }

  // Inicia el servidor TCP que escucha mensajes entrantes
  startServer() {
    const server = net.createServer((socket) => {
      socket.on("data", (data) => {
        const msg: Message = JSON.parse(data.toString()); // Convierte el mensaje recibido a objeto
        this.adjustClock(msg.clock); // Actualiza el reloj lógico

        // Si el mensaje recibido es de tipo START
        if (msg.type === "START") {
          console.log(`P${this.id} recibió START de P${msg.from} (nuevo clock=${this.clock})`);
          this.executeTask(); // Ejecuta su tarea

        // Si el mensaje recibido es de tipo DONE (orden de finalización)
        } else if (msg.type === "DONE") {
          console.log(`P${this.id} recibió DONE de P${msg.from} (nuevo clock=${this.clock})`);
          console.log(`P${this.id} finalizando proceso...`);
          process.exit(0); // Termina el proceso
        }
      });
    });

    // Inicia la escucha en el puerto correspondiente
    server.listen(this.port, () => {
      console.log(`Proceso P${this.id} escuchando en puerto ${this.port}`);
    });
  }

  // Función que simula la ejecución de una tarea (por ejemplo, cálculo o trabajo local)
  executeTask() {
    console.log(`P${this.id} ejecutando tarea...`);

    // Simula tiempo de trabajo (1s * número del proceso)
    setTimeout(() => {
      this.incrementClock();
      console.log(`P${this.id} completó su tarea.`);

      // Comportamiento específico de cada proceso
      if (this.id === 1) {
        // P1 inicia la cadena y luego espera la señal DONE de P4
        this.waitForDone();
        this.incrementClock();
        this.sendMessage(this.peers[0].port, { from: this.id, type: "START", clock: this.clock });
        console.log(`P${this.id} → P2: START (clock=${this.clock}) [sent]`);

      } else if (this.id === 2) {
        // P2 recibe START de P1, ejecuta su tarea y pasa el START a P3
        this.waitForDone();
        this.incrementClock();
        this.sendMessage(this.peers[0].port, { from: this.id, type: "START", clock: this.clock });
        console.log(`P${this.id} → P3: START (clock=${this.clock}) [sent]`);

      } else if (this.id === 3) {
        // P3 recibe START de P2, ejecuta su tarea y pasa START a P4
        this.waitForDone();
        this.incrementClock();
        this.sendMessage(this.peers[0].port, { from: this.id, type: "START", clock: this.clock });
        console.log(`P${this.id} → P4: START (clock=${this.clock}) [sent]`);

      } else if (this.id === 4) {
        // P4 es el último en la cadena
        // Cuando termina su tarea, notifica a todos que el sistema puede cerrarse
        console.log(`P4 notificando finalización a todos...`);
        for (const peer of this.peers) {
          this.incrementClock();
          this.sendMessage(peer.port, { from: this.id, type: "DONE", clock: this.clock });
          console.log(`P4 → P${peer.id}: DONE (clock=${this.clock}) [sent]`);
        }

        // Da un pequeño margen de tiempo antes de cerrar el proceso
        console.log(`P4 finalizando proceso...`);
        setTimeout(() => process.exit(0), 300);
      }

    }, 1000 * this.id);
  }

  // Mensaje informativo mientras el proceso espera el DONE de P4
  waitForDone() {
    console.log(`P${this.id} espera DONE de P4 para cerrar.`);
  }
}

// Configuración del sistema

// ID del proceso (se pasa como argumento al ejecutar el script)
const id = parseInt(process.argv[2]);
// Puerto asociado al ID (P1→4001, P2→4002, etc.)
const port = 4000 + id;

// Definición de todos los procesos (con host y puerto)
const allPeers = [
  { id: 1, host: "127.0.0.1", port: 4001 },
  { id: 2, host: "127.0.0.1", port: 4002 },
  { id: 3, host: "127.0.0.1", port: 4003 },
  { id: 4, host: "127.0.0.1", port: 4004 },
];

// Define con quién se comunica cada proceso:
// - P1 envía a P2
// - P2 envía a P3
// - P3 envía a P4
// - P4 envía los mensajes DONE a P1, P2 y P3
const peerMap: Record<number, { id: number; host: string; port: number }[]> = {
  1: [allPeers[1]], // P1 → P2
  2: [allPeers[2]], // P2 → P3
  3: [allPeers[3]], // P3 → P4
  4: [allPeers[0], allPeers[1], allPeers[2]], // P4 → P1, P2, P3
};

// Crea una instancia del proceso con su configuración correspondiente
const processNode = new Process(id, port, peerMap[id]);
processNode.startServer();

// Solo el proceso P1 inicia la ejecución (los demás esperan START)
if (id === 1) {
  const rl = readline.createInterface({ input: process.stdin, output: process.stdout });

  // Espera que el usuario escriba "go" para comenzar
  rl.question("P1 esperando tu señal para iniciar. Escribí 'go' y presioná ENTER...\n", (input) => {
    if (input.trim().toLowerCase() === "go") {
      console.log("P1 iniciando ejecución general...");
      processNode.executeTask();
    }
    rl.close();
  });
}
