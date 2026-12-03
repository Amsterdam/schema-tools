# ADR-0002: Exports bounded context

- **Status:** Draft
- **Date:** 2026-12-03
- **Applies to:** `amsterdam-schema`, `schema-tools`, and `dso-api`

## Context

Graph describes schema meaning and declared export options. Producing export
files also requires decisions about selected data, access restrictions,
file-type-dependent output, and artifact addressing. These decisions use schema
meaning but do not belong to the graph aggregate.

Putting export policy in Graph would couple the shared schema model to
export-specific rules. Leaving those decisions to individual format adapters
would duplicate policy and allow export production and documentation links to
drift apart.

## Decision

Treat Exports as a bounded context with its own domain model, distinct from Graph.
Authored export definitions remain dataset-version declarations in Graph;
Exports consumes and interprets them rather than becoming another authority for
schema meaning. It owns export selection, format-dependent output shape,
export-specific authorization, temporal-selection intent, and artifact addressing.

Exports consumes schema meaning from the materialized Graph and storage metadata
from the shared relational projection. It uses supplied physical mappings rather
than planning storage independently. Graph does not depend on export planning or
execution; export plans and produced files are not graph nodes.

Export planning and artifact addressing are pure domain responsibilities.
SQL construction, database access, encoding, packaging, retries, and publication
belong to execution adapters. Orchestration supplies evaluation facts and
deployment settings. Expected filenames and paths are not evidence of publication;
verified publication requires separate facts outside the graph.

This separation gives export rules their own model and evolution path without
making schema meaning format-specific. The cost is an explicit integration
boundary: Exports must interpret Graph concepts and shared physical mappings
consistently, rather than redefining them.

## Consequences

- Export rules have one owner; format adapters consume shared decisions rather
  than implementing independent selection policies.
- Export decisions can be tested without a database or blobstore. Production
  and documentation consumers share the artifact-addressing contract.
- Integration must preserve dataset-version context, canonical schema meaning,
  and physical mappings as the models evolve.
- Export authorization is not automatically the request-access policy.
- This is a model and responsibility boundary, not a requirement for separate
  services, deployments, or repositories. It does not claim that implementation
  is complete.

## Resources

- [ADR-0001: Schema authority and aggregate boundary](0001-schema-authority-and-aggregate-boundary.md)
- [Domain glossary](../DOMAIN-GLOSSARY.md)
- [Operations glossary](../OPERATIONS-GLOSSARY.md)
- [Architecture and application integration](../ARCHITECTURE.md#exports-ownership)
