"""The SDK from a shell, for the acceptance scenarios (features/clients.feature), with the
CLI's arguments and environment:
    PRECOG_URL=... PRECOG_KEY=... python3 drive.py append|read|tail <stream> [file] | ls
    ... python3 drive.py encode <stream> <file>...   (each file by a writer, then each again
    by a second writer of the same log: every one a retry)
    ... python3 drive.py claim|claim-encoded <stream> <file>...   (claims the stream, then
    appends each file: prints the claim and each append as JSON, epochs as strings)
    ... python3 drive.py owned <stream> <epoch> <file>   (appends under a claim made before)
    ... PRECOG_REPLICA=<name> PRECOG_EFFECTS=<file> python3 drive.py journal <stream>   (an
    agent's replica: as drive.mjs's)
    ... python3 drive.py agent <stream>   (an agent of the OpenAI Agents SDK, a Runner over a
    model that answers how many items it was given, its session a PrecogSession: a turn a line
    of stdin, a JSON line out each: `{"turn", "reply", "epoch"}` (its claim's), or `{"turn", "error"}` and status 3)
    ... python3 drive.py history <stream>   (a PrecogSession's get_items, as JSON)
    ... python3 drive.py journal-log <stream>   (claims the stream and prints each event of
    its log, as JSON, a line)
    ... python3 drive.py request <inbox> <reply_to> <id> <body>, reply <reply_to> <id>
    <timeout_ms> [<cursor>]   (an agent's requester: as drive.mjs's)
read and tail print an event a line, as a JSON string. A refusal ends it with status 3 and
`error: <the error's class> <status>` on standard error."""

import json
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from precog import Precog, PrecogError  # noqa: E402

op, stream, file = (sys.argv[1:] + ["", ""])[:3]
precog = Precog(os.environ["PRECOG_URL"], os.environ["PRECOG_KEY"])


def show(page):
    for e in page.events:
        print(json.dumps(e.body.decode()), flush=True)


try:
    if op == "append":
        with open(file, "rb") as f:
            print(json.dumps(precog.append(stream, f.read())))
    elif op == "encode":
        log = (f"drive-{os.getpid()}", time.time_ns())
        for w in (precog.writer(stream, *log), precog.writer(stream, *log)):
            # (a retry is the same request: the same event at the same time)
            for i, name in enumerate(sys.argv[3:]):
                with open(name, "rb") as f:
                    print(json.dumps(w.append(f.read(), time_us=i)))
    elif op in ("claim", "claim-encoded"):
        o = precog.claim(stream, encode=op == "claim-encoded")
        print(json.dumps({"epoch": str(o.epoch), "next_seq": o.next_seq}))
        for name in sys.argv[3:]:
            with open(name, "rb") as f:
                print(json.dumps({**o.append(f.read()), "epoch": str(o.epoch)}))
    elif op == "owned":
        with open(sys.argv[4], "rb") as f:
            print(json.dumps(precog.owner(stream, int(file)).append(f.read())))
    elif op == "journal":
        who, effects = os.environ["PRECOG_REPLICA"], os.environ["PRECOG_EFFECTS"]
        journal = precog.journal(stream)
        print(json.dumps({"epoch": str(journal.epoch)}), flush=True)
        for line in sys.stdin:
            step = line.strip()

            def tool(step=step):
                with open(effects, "a") as f:
                    f.write(f"{who} {step}\n")
                return {"by": who, "step": step}

            try:
                print(json.dumps({"step": step, "result": journal.step(step, tool)}), flush=True)
            except PrecogError as e:
                newer = f" {e.epoch}" if hasattr(e, "epoch") else ""
                print(json.dumps({"step": step, "error": f"{type(e).__name__} {e.status}{newer}"}), flush=True)
                sys.exit(3)
    elif op == "agent":
        import asyncio

        from agents import Agent, Model, ModelResponse, Runner, Usage, set_tracing_disabled
        from openai.types.responses import ResponseOutputMessage, ResponseOutputText
        from precog_agents import PrecogSession

        class Counting(Model):
            # (no network: it answers with how many items of history it was given, and the last)
            async def get_response(self, system_instructions, input, *args, **kwargs):
                # (a turn "hold: ..." waits, mid-turn, until the file PRECOG_HOLD names is there)
                while input[-1]["content"].startswith("hold") and not os.path.exists(os.environ["PRECOG_HOLD"]):
                    await asyncio.sleep(0.05)
                said = f"heard {len(input)}: {input[-1]['content']}"
                text = ResponseOutputText(type="output_text", text=said, annotations=[])
                out = ResponseOutputMessage(id="m", type="message", role="assistant", status="completed",
                                            content=[text])
                return ModelResponse(output=[out], usage=Usage(), response_id=None)

            def stream_response(self, *args, **kwargs):
                raise NotImplementedError

        set_tracing_disabled(True)
        agent, session = Agent(name="echo", model=Counting()), PrecogSession(stream, precog)
        print(json.dumps({"session": stream}), flush=True)
        for line in sys.stdin:
            turn = line.strip()
            try:
                result = asyncio.run(Runner.run(agent, turn, session=session))
                print(json.dumps({"turn": turn, "reply": result.final_output, "epoch": str(session._owner.epoch)}),
                      flush=True)
            except PrecogError as e:
                newer = f" {e.epoch}" if hasattr(e, "epoch") else ""
                print(json.dumps({"turn": turn, "error": f"{type(e).__name__} {e.status}{newer}"}), flush=True)
                sys.exit(3)
    elif op == "history":
        import asyncio

        from precog_agents import PrecogSession

        print(json.dumps(asyncio.run(PrecogSession(stream, precog).get_items())))
    elif op == "journal-log":
        owner, start = precog.claim(stream), 0
        while True:
            page = owner.read(start)
            for seq, body in page["events"]:
                print(body.decode())
                start = seq + 1
            if not page["events"] or start >= page["next_seq"]:
                break
    elif op == "read":
        page = precog.read(stream)
        while page.events:
            show(page)
            page = precog.read(stream, page.cursor)
    elif op == "tail":
        for page in precog.tail(stream):
            show(page)
    elif op == "request":
        asker = precog.requester(file)
        asker.request(stream, sys.argv[5], id=sys.argv[4])
        print(json.dumps(asker.cursor))
    elif op == "reply":
        cursor = sys.argv[5] if len(sys.argv) > 5 else None
        r = precog.requester(stream, cursor=cursor).reply(file, timeout=int(sys.argv[4]) / 1000)
        print(json.dumps(r.body.decode(), ensure_ascii=False) if r else "none")
    elif op == "ls":
        print("\n".join(precog.list()["streams"]))
    else:
        sys.exit(f"not an operation: {op}")
except PrecogError as e:
    newer = f" {e.epoch}" if hasattr(e, "epoch") else ""
    print(f"error: {type(e).__name__} {e.status}{newer}", file=sys.stderr)
    sys.exit(3)
