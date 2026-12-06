| Milestone                             | Implementation | Test | Document |
| ------------------------------------- | -------------- | ---- | -------- |
| M01 — Single-Process Dataflow Runtime | 🏗️              | 🏗️    | 🏗️        |
|                                       |                |      |          |
|                                       |                |      |          |

Read the [Tiny Flink book](https://58191554.github.io/tiny-flink/) for concepts and implementation guides.

Unit tests use [GoogleTest](https://google.github.io/googletest/) and live beside
the corresponding headers (for example, `src/core/id_test.cpp`). CMake downloads
the pinned GoogleTest 1.18.0 release on the first configuration, which requires
network access. Use CMake 3.16 or newer and a C++20-capable compiler.

The executor uses ZeroMQ (`libzmq`), discovered through `pkg-config`.
On macOS, install these with `brew install zeromq pkg-config`.
`ZmqChannel` sends `Record<std::string>`, `EndOfInput`, and `CancelRecord`:
the receiver binds a PULL socket and the sender connects a PUSH socket to the
same `ipc://` endpoint. Create channels after starting/forking worker processes.
Each channel owns its ZeroMQ context and must be used from one thread.
The optional constructor timeout is in milliseconds (`-1` waits indefinitely).
Send success means queued, not processed; keep the sender alive until the worker
has completed. Closing a channel discards its pending outbound messages.

```sh
cmake -S . -B build
cmake --build build
ctest --test-dir build --output-on-failure
```

Run only the ID tests:

```sh
ctest --test-dir build -R '^core\.id\.' --output-on-failure
```

Run only the type descriptor tests:

```sh
ctest --test-dir build -R '^core\.type_descriptor\.' --output-on-failure
```

Run only the record tests:

```sh
ctest --test-dir build -R '^core\.record\.' --output-on-failure
```

Run only the stream message tests:

```sh
ctest --test-dir build -R '^core\.stream_message\.' --output-on-failure
```

After editing code, repeat the build and test commands.
