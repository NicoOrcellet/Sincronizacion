// Definición de todos los tipos de mensajes intercambiados entre maestro y nodos
export type Message =
  | { type: "IDENTIFY"; id?: string }                // asignación de ID a un nodo
  | { type: "TIME_REQUEST"; t0: number }             // solicitud de hora actual
  | { type: "TIME_RESPONSE"; t0: number; nodeTime: number; id?: string } // respuesta del nodo
  | { type: "ADJUST"; delta: number; id?: string }   // ajuste que el maestro envía al nodo
  | { type: "PING" }                                 // opcional, para verificar conexión
  | { type: "GOODBYE" };                             // opcional, para desconexión limpia

// Función para convertir un objeto mensaje en una línea JSON lista para enviar por TCP
export function encode(msg: Message): string {
  return JSON.stringify(msg) + "\n";
}

// Dado un buffer con texto recibido, intenta separar líneas JSON completas
// Devuelve las que pudo parsear, y la parte restante (incompleta)
export function tryParseLines(buffered: string): { msgs: Message[]; rest: string } {
  const lines = buffered.split("\n");
  const rest = lines.pop() ?? ""; // última línea incompleta
  const msgs: Message[] = [];
  for (const line of lines) {
    if (!line.trim()) continue;
    try {
      const parsed = JSON.parse(line) as Message;
      msgs.push(parsed);
    } catch (e) {
      // Si hay una línea malformada, se ignora
    }
  }
  return { msgs, rest };
}
