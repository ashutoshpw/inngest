# Terminal data conformance literals

Inactive pure codec fixtures. Go is a transitional independent conformance oracle;
these scripts do not participate in production builds and must retire before the
final zero-Go repository/tooling gate.

`main.go.txt`, `finished.go.txt`, `history.go.txt` are the exact oracle sources.
Copy them to a temporary directory with `.go` suffixes; from the repository root,
run Go 1.26.4 with `GOTOOLCHAIN=local GOPROXY=off GOSUMDB=off go run -mod=vendor`
on those three files followed by `go-input.json`. Output must equal
`go-literals.json` byte-for-byte. Current corpus: 36 literal cases.

`finished.go.txt` is an exact extraction of executor.go's private
functionFinishedData declaration/setResponse/Map. It calls actual vendored
fatih/structs. Public SDK parser, Event/receiver, Identifier, history lifecycle,
CQRS history driver and event conversion execute unchanged. The minimal generation
loop pins explicit IDs/time; its outer user is unset. SQL data/user use the exact
manager json.Marshal projection. The captured lifecycle step count is 42; the
actual history SQL driver projects zero. Capturing Querier records data only.
No SQL storage/native execution proof is claimed.

Seven ordinary terminal canonical payloads, one recursive internal terminal and
one compact InternalV2 source have independent literal wire/hash expectations.
The independent Python assembler lives in the frozen oracle-and-controls archive;
it combines these Go literals with the documented field order, never Rust output.
Bindings include literal actual-Go identifier bytes; placeholder schedule digests
are data bindings rather than claims of a retained schedule witness. Actual private
service integration must validate the retained witness/native facts separately.

Canonical payload uses compact serde declaration order; generated publication and
delivery use Go escaping and the actual receiver's float64 phase. Raw overflow can
survive a recursion-suppressed finish and blocks generated delivery. Object/delivery
profile excludes non-scalar Unicode, sessions/invokes/correlation and depth >64;
raw syntax supports Go depth 10000 only where no unsupported delivery is needed.

Provenance, old formatter literal, exact overlay/base hashes, mutation logs and
commands are in the parent cache's receipt and task12 evidence. Existing 1497/2503
operation/source vectors remain unchanged.
