# GraphQL WebSocket client test

From the repository root, use the Node version in `.nvmrc` and run the pinned client against a local Cabby binary.

```sh
cargo build -p cabby-server --bin cabby
cd tests/e2e/graphql
npm ci --ignore-scripts
CABBY_BIN="$PWD/../../../target/debug/cabby" npm test
```

The tests use the Pusher suite's loopback server helper and the memory broker. They cover
a direct public stream and a local HTTP RPC service that simulates GraphqlChannel.
Both publish GraphQL results through the HTTP broadcast endpoint.
