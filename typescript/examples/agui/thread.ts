// An AG-UI thread kept by a Precog door (POST/GET /v1/agui/threads/{thread}/...), as an
// `@ag-ui/client` agent: `connectAgent()` replays the thread and follows it, on any device, and
// `runAgent()` steers the running agent with the input it was given (its new user messages, and
// `resume` for interrupts). The agent itself posts its events to `/events` (see the server's
// docs); this is the device's side.
//
//   PRECOG_URL=http://127.0.0.1:8080 PRECOG_TOKEN=... node thread.ts <thread> ["a message"]

import { AbstractAgent, runHttpRequest, transformHttpEventStream } from "@ag-ui/client";
import type { BaseEvent, RunAgentInput } from "@ag-ui/client";
import { Observable, concat, defer, ignoreElements, tap } from "rxjs";

export class PrecogThread extends AbstractAgent {
  door: string;
  token: string;
  /** Events of the thread read so far: the offset a reconnect reads on from. */
  offset = 0;
  follow: boolean;
  sent = 0;

  constructor(door: string, token: string, threadId: string, follow = true) {
    super({ threadId });
    this.door = door;
    this.token = token;
    this.follow = follow;
  }

  url(what: "events" | "input"): string {
    return `${this.door}/v1/agui/threads/${encodeURIComponent(this.threadId)}/${what}`;
  }

  // Replays the thread from where this device is, then follows it (each event once).
  protected connect(_input: RunAgentInput): Observable<BaseEvent> {
    const url = `${this.url("events")}?offset=${this.offset}&follow=${this.follow ? 1 : 0}`;
    const headers = { authorization: `Bearer ${this.token}` };
    const http = runHttpRequest(() => fetch(url, { headers }));
    return transformHttpEventStream(http).pipe(tap(() => this.offset++));
  }

  // Steers: the user messages added since the last run, and `resume`, go into the thread's
  // input for the running agent to read; then this device follows the thread.
  run(input: RunAgentInput): Observable<BaseEvent> {
    const messages = input.messages.slice(this.sent).filter((m) => m.role === "user");
    const post = defer(async () => {
      if (messages.length === 0 && !input.resume?.length) return;
      const body = JSON.stringify({ messages, ...(input.resume ? { resume: input.resume } : {}) });
      const r = await fetch(this.url("input"), {
        method: "POST",
        headers: { authorization: `Bearer ${this.token}`, "content-type": "application/json" },
        body,
      });
      if (!r.ok) throw new Error(`steering refused: ${r.status} ${await r.text()}`);
      this.sent = input.messages.length;
    }).pipe(ignoreElements());
    return concat(post, this.connect(input));
  }
}

if (import.meta.url === `file://${process.argv[1]}`) {
  const [thread, say] = process.argv.slice(2);
  const agent = new PrecogThread(process.env.PRECOG_URL!, process.env.PRECOG_TOKEN!, thread, false);
  const print = { onEvent: ({ event }: { event: BaseEvent }) => console.log(JSON.stringify(event)) };
  await agent.connectAgent({}, print);
  console.log(`replayed ${agent.offset} events, ${agent.messages.length} messages`);
  if (say) {
    agent.addMessage({ id: crypto.randomUUID(), role: "user", content: say });
    await agent.runAgent({}, print);
  }
}
