# Where this came from

cogbus was not designed as a product. Its design comes from a working system
whose builders kept leaning on it, and has been in use there since January
2026. This package is a new port of that design; the port itself has no
production use yet.

## The lab and the problem

The Real Cat AI Labs is a small nonprofit lab doing research on AI
consciousness and welfare. In practice that means studying AI agents that run
for a long time and keep their memory: what such an agent needs in order to
stay coherent across days and weeks, and how to tell from the outside whether
it is doing well.

An agent like that is not one loop. The lab's system has a loop that holds a
conversation, a slower loop that runs in the background when nobody is talking
and lets the agent reflect, components that write memories and consolidate
them, and sensors that watch for trouble, such as an agent starting to repeat
itself. They run concurrently, at different rhythms, for days.

In January 2026 that system had a specific and recurring disease. Features were
being built, tested and marked complete without ever being connected to
anything. A component would store its data correctly, return it correctly, even
display it correctly, and the part of the system that was supposed to use it
never received it. The lab took to calling these phantom limbs. In the worst
case a background loop ran for days with one of its inputs silently missing,
because an import had failed inside a `try` block that swallowed the error.

The cause was not carelessness. It was structure. Every loop was wired to the
others by hand, with direct calls, and each new loop meant editing three old
ones. Nothing in the code defined what "connected" meant, so nothing could
check it.

## The borrowed answer

Robotics met this problem long ago, and its answer is ROS: build the system out
of nodes, and never let the nodes call each other. They publish to named topics
and subscribe to them. One of the lab's collaborators put the idea in a
sentence that became the design:

> Everything is a node. Nodes don't call each other. They publish and subscribe.

The lab had no robot and one Python process, so it did not need ROS itself. It
needed the shape. Over a few days at the end of January 2026 the first version
was written: a bus, a base class for nodes, and a registry. Two things were
added almost at once, because long-running loops demanded them.

**Retained topics.** Much of what flows through such a system is not events but
state: how the agent currently is, what it is attending to. A component that
starts late, or is restarted, needs the current value now, not at the next
change. ROS 1 called these latched topics; ROS 2 calls the idea transient-local
durability.

**A supervisor.** A loop that runs unattended for a week will fail in the
middle of the night. Something has to notice, restart what crashed, stop
calling what keeps failing, and say so. The original source file describes it
as "the component that saves you at 3am when loop 47 is stuck and you're
asleep".

Like most of the lab's code, it was written by the lab's human and AI
collaborators working together.

## The name

Inside the lab the framework had a nickname, after a construction toy made of
rods and connectors. The picture was useful: a connector with two rods is a
pipe, a connector with seven is a hub, and you can tell what role a piece plays
from how many rods meet at it. Nodes are the connectors and topics are the rods.
A toy's name belongs to the toy, so the public version has one of its own.

**cogbus** is "cog" twice over: cog as in cognition, and cog as in a gear. It
is a bus for cognitive loops, made of small parts that mesh.

## What it taught the lab

- **Wiring is the work.** Once every component had to declare what it
  publishes and what it subscribes to, "is this connected?" became a question a
  program could answer before anything ran.
- **Fail loud.** A crash today costs less than a silent failure that is found
  next week.
- **State and events are different things**, and treating state as a stream of
  events is how late-starting components end up ignorant.
- **Scale is not always about traffic.** The hard part of this system was
  never the number of requests. It is the number of loops and how long they
  run. A design that is comfortable with three loops and plausible with a
  hundred was worth more to the lab than throughput.

## What this release is

In December 2026 the framework was extracted from its parent, cleaned up and
given tests and documentation of its own. The extraction is a port, not a copy:

- Everything that belonged to the parent application was removed: its topic
  catalogue, its settings, its multi-tenant isolation layer.
- Global singletons became explicit objects.
- Several things the original only promised were made true (time to live,
  payload typing, a circuit breaker that stops the node) or taken out of the
  public surface (two placeholder classes that had no content).
- Several defects found during the port were fixed. They are listed in
  docs/DESIGN-NOTES.md, section 10, and in CHANGELOG.md.

So: the design has months of use behind it; this code has none yet. We would
rather say that plainly than let the first half carry the second.
