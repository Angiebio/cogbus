# Security

## Reporting a problem

Please write to **innovate@therealcat.ai** and not in a public issue. Say what
you found, which version, and how to reproduce it if you can. We are a small
lab: we will answer as soon as we are able, and we will credit you in the
changelog unless you would rather we did not.

## Supported versions

Fixes go into the latest release. cogbus is at 0.x, so there are no
long-term support branches.

## What to expect of the framework

cogbus is in-process plumbing, not a security boundary. Every node on a bus is
ordinary Python code in the same process:

- any code that holds the bus can publish on every topic the bus accepts, and
  subscribe to all of them with `**`;
- payloads are passed by reference and are read-only only at the top level;
- topic schemas catch mistakes, not malice.

Do not use topics to keep mutually untrusting code apart. A way for one
well-behaved node to bring down the dispatcher, to hang `stop()` despite the
documented deadlines, or to make a restarted node act on a lifetime that has
ended is a bug we want to hear about.
