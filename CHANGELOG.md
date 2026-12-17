# Changelog

## Unreleased

- Move queue arrival and removal writes off proxy callbacks. Preserve their
  order across reconnects and reject invalid entries without blocking the queue.
- Document a dedicated SSH connection for remote queue coordination.
- Exercise repeated queue handoffs with a protocol client in the isolated
  capacity test.
- Count only transfers actually sent toward AJQueue's retry limit. Waiting for
  another edge or the coordinator no longer exhausts the limit.
- Merge each edge heartbeat and queue snapshot into one coordinator transaction.
- Read queue snapshots without taking a SQLite write lock.
- Flush coordinator request logs as they are written and include SQLite's safe
  error text in request-failure logs.
- Use a four-second request timeout and two-second poll interval in the edge
  defaults and example configuration.
- Cover concurrent refreshes and expired queue claims in the Python suite.
