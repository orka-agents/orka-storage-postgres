# Contributing to orka-storage-postgres

This project welcomes contributions and suggestions. Most contributions require you to agree to a
Contributor License Agreement (CLA) declaring that you have the right to, and actually do, grant us
the rights to use your contribution. For details, visit [Contributor License Agreements](https://cla.opensource.microsoft.com).

When you submit a pull request, a CLA bot will automatically determine whether you need to provide
a CLA and decorate the PR appropriately (for example, status check or comment). Simply follow the
instructions provided by the bot. You will only need to do this once across all repos using our CLA.

## Code of Conduct

Help us keep this project open and inclusive. Please read and follow our [Code of Conduct](CODE_OF_CONDUCT.md).

## Security issues

Please do not report security vulnerabilities through public GitHub issues. See [SECURITY.md](SECURITY.md)
for security reporting guidance.

## Issues and feature requests

Use GitHub Issues to report bugs and request features. Before opening a new issue, please search
existing issues to avoid duplicates. For feature work, please open or comment on an issue before
starting a large implementation so maintainers can confirm the direction.

Changes to the storage contract itself belong in [Orka](https://github.com/orka-agents/orka), which
owns `pkg/storage/v1` and its conformance suite.

## Commit sign-off

Please sign commits with a Developer Certificate of Origin style `Signed-off-by` line:

```bash
git commit -s -m "type(scope): describe the change"
```

## Pull requests

Before submitting a pull request:

1. Fork the repository and create a branch for your change.
2. Keep the change focused and avoid unrelated edits.
3. Add or update tests and documentation when they are relevant to the change.
4. Run the appropriate build, lint, and test commands.
5. Open a pull request with a clear description of the change and verification performed.

## Build and test

Common commands:

```bash
go build ./...          # Build the adapter
go vet ./...            # Vet
golangci-lint run       # Lint
go test ./...           # Run Go tests
```

Tests that need PostgreSQL read a connection string from `ORKA_STORAGE_POSTGRES_TEST_DSN` and skip
when it is unset. Each test case works in its own schema, so one local database serves every test:

```bash
docker run -d --name orka-storage-postgres-test -p 5432:5432 \
  -e POSTGRES_PASSWORD=postgres postgres:17
ORKA_STORAGE_POSTGRES_TEST_DSN='postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable' \
  go test ./...
```

The design and the order in which the provider is built are described in
[docs/design.md](docs/design.md).
