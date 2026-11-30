# Apache Fluss Examples

Self-contained, runnable examples for [Apache Fluss](https://fluss.apache.org/).

Each example lives in its own top-level directory with pinned runtime and dependency versions, explicit prerequisites, step-by-step run and verification instructions, and cleanup commands.

## Examples

> **Status:** This repository has just been initialized and does not yet contain any published examples on `main`. Runnable examples will be added through pull requests and listed here once merged.

Until the first examples are published, see the [Apache Fluss website](https://fluss.apache.org/) and the [Apache Fluss repository](https://github.com/apache/fluss) for documentation and project information.

## How Examples Are Organized

Each example is structured as an independent top-level directory rather than sharing a single global setup, so readers can try one scenario without configuring unrelated components. Every example directory provides:

- A `README.md` describing what the example demonstrates, its prerequisites, and how to verify the results
- Pinned versions for Apache Fluss, connectors, and any companion runtimes
- Self-contained setup, execution, and cleanup instructions

## Contributing an Example

To contribute a new example via pull request:

1. Place the example in its own top-level directory with a clear, descriptive name.
2. Keep the example self-contained with pinned dependency and runtime versions.
3. Include a `README.md` covering prerequisites, step-by-step run and verification instructions, and cleanup commands.
4. Add an entry for the example to the **Examples** section of this root `README.md` in the same pull request.

## Resources

- [Apache Fluss Website](https://fluss.apache.org/)
- [Apache Fluss GitHub Repository](https://github.com/apache/fluss)
