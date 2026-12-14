# Analysis

## Purpose of the task
Measure network throughput between two fixed points.

### Real usage example
A similar project could be used to measure networking speed. The cheapest AWS EC2 burstable machines have a low
baseline network speed. For a project with significant networking demand it could be used to compare instance types
and find the cost-effective one.

## Risks
By design the code generates a lot of data and temporarily floods the network.
The task does not define the environment it will be deployed in.

## Assumptions
Mixed deployment: part inside a "production" architecture, traffic going over the open internet.

* To limit flooding of the network by a malicious actor, I chose mutual TLS: proven and simple to use.
* Two CAs: measurement (Client <-> Target) and API (CLI <-> Client), so an API certificate cannot generate traffic.
* Authorization is simple: any authenticated Client can test any Target.
* The list of allowed targets is static, easy to review and maintain.
* Certificates and CAs are valid 7 days by default: a forgotten deployment stops working on its own within a week.
* The PoC uses a self-signed CA. It allows a simple test on localhost, or later a certificate management system
  without code changes.
* mTLS protects the network, not the hosts: anyone with access to the CLI container or the certificate volume has
  the keys. Protecting the hosts is out of scope.
* A plaintext mode could give better precision or lower CPU usage, but the task does not ask for it.
* TLS reduces the maximum speed we can measure. Only localhost measurements should be affected; real network
  throughput is expected to stay below the TLS limit.
* Mutual TLS does not work through a TLS-breaking proxy. This is intentional: it limits unexpected usage that could
  bring unknown security problems.
* Requirements will probably change and the short-term PoC may become a core part of the business. There is not
  enough information or time for a proper security analysis, so the code must be simple and hard to misuse.

## Design
* PostgreSQL in Docker (the solution preferred in the task).
* One or more Client services sharing the same database; one or more Target services.
* Tests are CPU and network heavy. To make results more repeatable, only one test runs at a time:
  the Target rejects a new test until the last one has finished.
* The Client service supports a short queue of tests (implemented on branch `extensions`; the core rejects
  a second run with 409).
* Coordinating multiple Client services (a fair queue) is out of scope; the Target only refuses.
* Running tests in parallel is out of scope.
* Tests are grouped into runs; a run contains latency, download and upload tests (or a subset), one after another
  in this fixed order, with no gap between them.
* Transferred data is pseudo-random, so it cannot be compressed. With TLS in place and HTTP compression disabled
  the risk is low, but so is the cost.
* To avoid the cost of the random generator, a buffer of random data is generated once at start, shared by all
  tests and repeated to get the required amount of data.
* The buffer is limited to 1 MB by default to control memory usage. Gzip has a 32 kB history, so 1 MB is safe;
  Brotli's can be up to 16 MB, out of scope.
* An unencrypted transfer mode is out of scope.
* If a service restarts, the running test is marked interrupted; there is no recovery.
* Queued tests are stored in the database (branch `extensions`). After a restart the queue is empty, so a restart
  cannot flood the network.
* A failed test does not stop the others; the run is then `partial`, or `failed` if every test failed.
* There is no API to stop a running test.
