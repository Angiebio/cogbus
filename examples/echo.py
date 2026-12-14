"""The smallest useful system: one loop that echoes what it hears.

    chat/input  ->  [echo]  ->  chat/response  ->  print

Run it, after `pip install -e .` from the repository root (see README.md):

    python examples/echo.py

The example imports the package the way your own code would, so it needs
the package installed; it does not reach into src/ by itself.
"""

import asyncio

from cogbus import LoopNode, Message, MessageBus


class Echo(LoopNode):
    NAME = "echo"
    SUBSCRIBES_TO = ["chat/input"]
    PUBLISHES_TO = ["chat/response"]

    async def process(self, message):
        # reply() keeps the trace_id, so the answer can be tied to the question.
        return message.reply("chat/response", {"text": f"echo: {message.payload['text']}"})


async def main():
    bus = MessageBus()

    async def show(message):
        print(f"[{message.source}] {message.payload['text']}")

    bus.subscribe("chat/response", show, name="printer")
    echo = Echo(bus)

    await bus.start()
    await echo.start()

    for text in ("hello", "is anyone there?"):
        await bus.publish(Message("chat/input", {"text": text}))
    await bus.drain()          # wait until everything queued has been delivered

    await echo.stop()
    await bus.stop()
    print(f"{bus.stats()['delivered']} deliveries, {echo.stats.processed} messages processed")


if __name__ == "__main__":
    asyncio.run(main())
