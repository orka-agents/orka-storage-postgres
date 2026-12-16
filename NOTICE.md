# Third-Party Notices

This file records notices for third-party source intentionally included in
orka-storage-postgres. Go module dependencies are listed in `go.mod`, and
generated release SBOMs provide dependency and image-content detail for
package-manager dependencies, base image contents, and platform packages.

## Orka storage contract

`third_party/orka-storage` contains a copy of the
`github.com/orka-agents/orka/pkg/storage` module, the storage contract and its
wire protocol, from [Orka](https://github.com/orka-agents/orka). `go.mod`
replaces that module with this copy.

Copyright (c) Microsoft Corporation.

The copied source is licensed under the MIT License. See
`third_party/orka-storage/LICENSE`.
