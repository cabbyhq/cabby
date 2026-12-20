# GraphQL WebSocket client test

From the repository root, use the Node version in `.nvmrc` and run the pinned client against a local Cabby binary.

```sh
cargo build -p cabby-server --bin cabby
cd tests/e2e/graphql
npm ci
CABBY_BIN="$PWD/../../../target/debug/cabby" npm test
```

The test reuses the Pusher suite's loopback server helper, enables GraphQL on the same
listener, and publishes a GraphQL result via HTTP. It uses the memory broker.
