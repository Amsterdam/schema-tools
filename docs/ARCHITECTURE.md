# Architecture and application integration

This document defines architectural responsibilities and integration contracts,
not implementation status.

The [domain glossary](DOMAIN-GLOSSARY.md) defines Graph and Exports vocabulary.
The [operations glossary](OPERATIONS-GLOSSARY.md) defines Import and DB vocabulary,
including catalog management, database storage, and permission application.
The glossaries organize vocabulary, not bounded contexts. Schema-change and
access-policy decisions are domain behavior; physical representations and
execution have separate owners.

The diagram groups responsibilities into horizontal layers, not prescribed
packages or bounded contexts. Upward arrows show materialization and planning
results; downward arrows show workflow invocation and storage writes. They are
not Python import dependencies or a required execution sequence. Applications
also supply evaluation facts, as described below.

```mermaid
flowchart BT
    subgraph apps["Applications and orchestration"]
        direction LR
        appConfig["Configuration<br/>Repositories and startup"]
        appFacts["Evaluation facts<br/>User scopes, filters,<br/>version and deployment options"]
        appCoord["Orchestration and enforcement<br/>Coordinate workflows,<br/>apply permission decisions"]
        appConfig ~~~ appFacts ~~~ appCoord
    end

    subgraph consumers["Consumer adapters"]
        direction LR
        representations["Framework and API projections<br/>Models, external names,<br/>serialization"]
        database["Database execution<br/>Table management, data import,<br/>permission application"]
        exportExec["Export execution<br/>Queries, encoding,<br/>packaging and publishing"]
        representations ~~~ database ~~~ exportExec
    end

    subgraph planning["Domain and pure planning - no I/O"]
        direction LR
        graphModel["Graph<br/>Schema meaning, access policy,<br/>schema-change decisions"]
        relational["Shared relational projection<br/>Physical layout and<br/>row/value mappings"]
        exportPlans["Exports<br/>Selection, output shape,<br/>artifact addressing"]
        graphModel ~~~ relational ~~~ exportPlans
    end

    subgraph repositories["Repository adapters"]
        direction LR
        sourceRead["Read sources<br/>Filesystem, HTTP, catalog"]
        normalize["Normalize<br/>Parse definitions and values"]
        assemble["Materialize<br/>Resolve references,<br/>assemble shared graph objects"]
        sourceRead ~~~ normalize ~~~ assemble
    end

    subgraph sources["Definition authority and external resources"]
        direction LR
        definitions["Definition authority<br/>amsterdam-schema<br/>Authored definitions and validation"]
        resources["External resources<br/>Database records, export blobstore,<br/>SQL sidecars"]
        definitions ~~~ resources
    end

    sources -->|"Definitions / catalog"| repositories
    repositories -->|"Resolved graph"| planning
    planning -->|"Plans and decisions"| consumers
    consumers -->|"Results and representations"| apps
    apps -->|"Invoke workflows"| consumers
    consumers -->|"DB writes / blobstore publication"| sources
```

## Where applications hook in

| Application / workflow | Integration |
| --- | --- |
| Application startup | Configure a repository adapter and call `materialize()` once per shared snapshot. Pass the finished graph to consumers; do not attach loaders to domain nodes or load schemas during navigation. Cache invalidation is explicit via `clear()`. |
| `dso-api` | Use the graph's schema meaning through ORM and API projections. The request adapter supplies user scopes and fixed filter facts to the access-policy domain module; enforcement consumes its permission decisions. Export documentation uses export definitions plus the shared artifact-addressing contract; generating links does not require resolving export selections to database tables. |
| `amsterdam-schema-api` | Use the API/schema-document projection and Django metadata integration. Obtain original authored input separately when exact source reproduction is required. |
| Django CLI / `import_schemas` | Materialize incoming schema definitions and the previous catalog baseline, identify changed/new imports without writes, then obtain a schema-change plan using the shared relational projection's physical mappings. Persist metadata and execute table migration/reset and optional table creation phases only after planning succeeds. Catalog reconciliation, soft deletion, schema restoration, and view policy remain separate. |
| CLI / `permissions apply` | Derive and apply database grants from schema definitions, profiles, and additional grants using shared physical mappings. Use scope roles, write roles, and filtered roles; create missing roles or revoke old grants only when requested. This is not per-request access-policy evaluation. |
| CLI / deployment / import / export jobs | Use the relevant storage, authorization, import, or export consumer. SQL sidecars, engines, storage clients, and execution stay outside the domain. |

Applications own configuration, evaluation facts, workflow selection, and
enforcement. Domain and pure-planning modules return meaning and decisions;
consumer adapters translate those into framework objects, external representations,
and storage operations. Database reads/writes, catalog persistence, export-file
encoding, and blobstore publication belong to adapters, not the shared graph.

## Definition authority and materialization ownership

`amsterdam-schema` owns authored definitions and their validation contracts.
Definitions are validated before materialization; assembly does not repeat
authored-schema or graph-wide validation. Catalog descriptions and generated
models are projections, not independent authorities for schema meaning.

Repository adapters implement `materialize()` and `clear()` for the complete
configured collection. They read filesystem/HTTP sources or stored catalog
descriptions, normalize values, and resolve references during private assembly,
including cycles and shared object identities. Retrieval and resolution failures
are reported explicitly; consumers receive a finished graph, not partially
loaded objects.

The database graph_snapshot contract defines the catalog adapter's persistent
read/write projection, legacy limitations, and metadata-only import integration.

`Graph` is the root aggregate for the resolved graph and shared identities;
`Dataset` owns dataset-local meaning. Graph construction indexes supplied nodes
without resolving their references. Domain objects express behavior through
their state and direct relationships, with no loader, repository, or
ancestor-based context recovery during navigation. A missing optional relationship
means it does not apply, not that loading is unfinished.

## Shared relational projection ownership

One shared projection module describes the PostgreSQL/PostGIS layout within the
same bounded context as Graph; it does not introduce a separate
relational-storage bounded context. Its physical model remains outside
`Graph`. Generated nested/through tables and synthetic storage columns are
projection objects, not authored graph nodes.

Planning owns physical names, tables, columns/types, keys, relationships, deployed
index/constraint intent, and schema-to-row/value mappings. Dataset-version context
and deployment options are explicit inputs. Default and import-staging layouts
may be different plans; every consumer uses the corresponding resolved mappings
rather than applying independent physical-name overrides afterward.

The model describes the complete layout, independent of caller or export scopes.
Explicit origins connect physical objects to canonical authored tables/fields
and source paths; generated objects record their storage purpose without
inventing authored nodes. Mappings connect authored/version contexts to shared
physical objects without changing graph identity. Access policy, export planning,
and permission application retain their own rules and use this provenance.

SQLAlchemy and Django adapters create framework objects from the shared model.
Python class/attribute names, framework registration, and framework-only
declarations remain adapter-specific. Import adapters normalize source-specific
records into schema-oriented values before executing the shared row mappings.
For example, input names specific to GOB (Generieke Ontsluiting Basisgegevens)
stay in the import adapter; consumers of physical mappings do not need to
understand that source system.

Relational planning describes storage; it does not execute renames, data
migrations, or constraint deployment. It does not perform database reflection or
repeat authored-schema validation. Deployed layouts, key encodings,
generated-table conventions, and intended mappings remain compatibility contracts.
A Django relationship is not automatically a deployed foreign-key constraint.
The Django-only string-identifier slash constraint is an adapter compatibility
distinction, not permission to add or remove a database constraint. Unmanaged
models can still be explicitly created: table creation calls Django's schema
editor, and migration states override the managed flag. Establish actual and
intended deployment through those paths before classifying a declaration as
framework-only.

Generated composite-key storage fields, their encodings, and storage-specific
faker instructions belong to the relational projection, not JSON graph
materialization. The graph retains authored `id` fields and logical identifier
membership. Factories, import mapping, export integration, permission application,
and external callers consume the shared physical mappings without duplicate
planning paths.

This module provides depth at a shared planning seam. Layout and mapping tests
exercise its interface without a live database or framework registry; adapter
integration tests verify translation. Physical rules gain locality and consumers
gain leverage instead of rediscovering storage meaning independently. Plans
contain neither live connections nor ORM classes.

## Schema changes ownership

The [schema changes](DOMAIN-GLOSSARY.md#schema-changes) domain module in the Graph
context decides compatibility and coordinated table migration, reset, or skip
actions. It remains outside `Graph`. Shared relational projection planning
owns the intended layout; schema-change planning decides what to do when that
layout changes. The Django adapter owns migration autodetection, model states,
app-registry handling, SQL generation, and execution.

The comparison baseline is the previous catalog schema definition, not a verified
account of the physical database. [Schema import](OPERATIONS-GLOSSARY.md#import)
updates catalog descriptions; metadata-only imports or disabled table migrations
can advance that baseline without applying physical changes. The baseline does
not track last-applied deployment state; planning does not add database reflection
or an existence preflight.

Orchestration supplies the changed/new import selection, explicit deployment
options, and materialized previous/incoming schema context. Graph completeness
does not expand the action scope: other loaded schemas supply reference context
only. Unchanged imports do not become database-convergence operations. Catalog
soft deletion and schema restoration, metadata synchronization, and
view-deployment policy are application orchestration responsibilities, not rules
of the schema changes module.

The shared relational projection's physical identity mappings identify one
coordinated decision per shared database table while retaining all authored/version
origins. A decision can include ordered migration/reset and optional creation
phases; it is not necessarily one mutually exclusive operation. Phase ordering,
eligibility checks, and already-exists handling remain part of the deployment
contract. Catalog presence does not prove physical table presence.

Compatibility decisions use the previous table's status. A breaking change to an
under-development table selects reset when table creation is enabled; otherwise,
migration is skipped without dropping the table. Removed tables and versions are
skipped, and associated generated-table effects remain part of reset behavior.
The Django adapter suppresses generated SQL type-alteration statements.
Compatibility assessment is separate from authored-schema validation and does
not implicitly change destructive-change policy.

Compute the complete selected schema-change plan before metadata or DDL
writes. Conflicting decisions for one physical target fail the selected import
before mutation, identifying the target and relevant dataset/version contexts;
do not apply a partial plan. Django import owns transaction boundaries and
execution-error handling. Planning does not execute SQL or guarantee that
deployment will succeed; it does not itself provide a dry-run command.

The module provides depth at one planning seam: the interface is the test surface
for compatibility and action decisions without Django, a database, or an app
registry. This gives policy locality and callers leverage. Adapter integration
tests retain coverage of actual columns, generated tables, multiple versions,
flags, SQL suppression, and transaction behavior. Consumers use the planning
interface rather than duplicating policy paths.

Schema import orchestrates incoming definition materialization, catalog baseline
materialization, schema-change planning, and metadata/deployment execution. The
DB-backed repository supplies the catalog baseline; the shared relational
projection supplies physical mappings. NDJSON record loading is a separate import
workflow.

## Access-policy ownership

The [access-policy](DOMAIN-GLOSSARY.md#access) module belongs to the Graph context
alongside the graph, not to a separate bounded context. It owns dataset/table/field
read decisions, field-filter permissions, profile activation, permission precedence,
and mandatory-filterset applicability. It uses canonical graph objects and
`Permission` values, preserving permission levels and source attribution.
The implicit caller scope `OPENBAAR` is a policy rule.

The request adapter supplies user scopes and effective filter identifiers:
non-empty explicit filters plus implicit identifier filters from detail routes.
Exact filter matching is preserved; `postcode[like]` does not satisfy a mandatory
`postcode` filter. Credential extraction and request parsing stay in the adapter;
profile applicability is decided by the domain, not precomputed by the adapter.

Each evaluation context has fixed facts. Adding implicit filters creates a new
context; any memoization belongs only to that context. The shared graph never
stores caller facts or request-specific decisions, and evaluating policy performs
no I/O. Request enforcement, row-level SQL generation, permission application, and
export-specific authorization remain separate responsibilities.

The policy module provides depth at one seam: callers supply facts and consume
decisions without coordinating rules across graph nodes. This gives policy
changes locality and tests leverage through the same interface callers use.

Schema-tools and its callers, including dso-api middleware, permissions, filters,
temporal queries, MVT handling, and serializer tooling, consume one access-policy
implementation. Startup and model/profile integration provide shared canonical
graph objects; request handling does not reconstruct the graph or duplicate
policy rules.

## Permission application ownership

[Permission application](OPERATIONS-GLOSSARY.md#permissions) deploys database
grants derived from schema definitions and profiles, together with any additional
grants. Its consumer uses the shared relational model to identify database tables,
columns, and associated sequences. Scope roles, dataset-wide write roles, and
optional role creation and grant revocation are part of this workflow.

Filtered roles inherit ordinary scope-role privileges and receive additional
profile-based grants for access requiring mandatory filter sets. The application
must enforce those filters; neither a database role nor a database grant performs
request-access-policy evaluation or field-value transformations.

Database scope/profile rules and scope-to-role normalization are separate from
request-access-policy evaluation. Permission application uses the shared
relational projection's physical mappings and executes database changes outside
`Graph`; the operations vocabulary does not introduce a new bounded context.

## Exports ownership

[Exports](DOMAIN-GLOSSARY.md#exports) has its own domain model, distinct from Graph.
The export-planning module resolves an export definition using schema meaning and
supplied storage-projection metadata. It owns selected projections, scope-visible
fields, format-dependent output shape, temporal-selection intent, and
related-geometry requirements. It produces a complete plan for one export definition
before any of that definition's output files are written.

The export definition supplies dataset-version context, table identifiers or `*`,
scopes, and file type. Wildcard selection expands only to authored tables in that
dataset version. Nested/through projections require explicit identifiers and are
resolved through the shared relational model, not additional graph nodes.

Selection omits scope-hidden fields and format-excluded fields. A selected,
visible field whose required projection mapping cannot be resolved fails planning
explicitly. A mapped table or column missing from the actual database fails during
execution, with no database-existence preflight or reflection fallback. Validated
definitions are a precondition; planning does not repeat authored-definition
validation or redefine whether empty selections are allowed.

SQLAlchemy and ogr2ogr are execution adapters for the plan, not independent
owners of selection rules. SQL construction, database access, row encoding,
ZIP creation, filesystem operations, retries, and uploads stay outside domain
planning. Plans do not contain live engines or storage clients. Output files for
an export definition whose planning or execution fails are not published; other
definitions can continue with an explicit recorded failure.

Execution respects the selected contents, ordering, format conventions,
filenames, and public/confidential routing. Planning receives a timestamp;
orchestration supplies the default time. SQLAlchemy exports filter on the first configured temporal
dimension, while GeoPackage does not apply temporal filtering. Changes to this
temporal-selection behavior require an explicit decision.

Artifact addressing is a shared export-definition-based contract within export
production. Both planning and dso-api use it without requiring database access or
a full plan merely to obtain expected filenames and relative paths. Deployment
settings supply public/confidential base URLs. Export authorization is not
automatically the request-access policy.

This module provides depth by keeping export decisions behind one planning seam:
tests exercise that interface without database or filesystem dependencies.
Execution adapters consume those decisions, giving rules locality and callers
leverage without duplicating planning per format. Format adapters, orchestration,
and dso-api's export-definition/addressing integration consume the shared planning
and addressing contracts rather than maintaining independent export-policy paths.

The graph does not depend on these consumers or applications. Generated storage
tables and persisted Django metadata are projections, not additional schema
authorities. Export production and link generation use the same artifact-addressing
contract, but an expected filename or URL is not evidence that a file exists in
the blobstore. Verified publication status requires separate publication facts
outside the graph.
