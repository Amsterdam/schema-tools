# Domain glossary

Catalog management and database terminology are defined in the
[operations glossary](OPERATIONS-GLOSSARY.md).

## Graph

This context describes datasets, their structure and relationships, access rules,
and declared export options.

### Definitions

**Schema definition**:
A description of a **Dataset**: its **Tables**, **Fields**, relationships,
metadata, and access rules in JSON conforming to the metadata JSONSchema.

**Dataset**:
A named collection of related **Tables**, with shared metadata and a
**Publisher**. A dataset can have multiple **Dataset versions**.

**Dataset version**:
A named version of a **Dataset** that specifies which **Table versions** it
contains. It is distinct from a version of an individual data record.

**Table**:
A schema-defined collection of records described by **Fields**, an
**Identifier**, and any relationships or access rules.

**Table version**:
A version of a **Table** definition. The same table version can be included in
more than one **Dataset version**.

**Table status**:
The declared maturity or availability of a **Table version**, such as under
development, stable, or discontinued. It does not indicate whether its database
storage exists.

**Field**:
A named property of a record in a **Table**, with a type and any constraints or
access rules. Object and array fields can contain further fields.

**Identifier**:
One or more **Fields** whose values identify a record in a **Table**.
It is distinct from the identifier of the table or field definition itself.

**Publisher**:
The party responsible for publishing a **Dataset**. A publisher can also own
**Scopes**.

**Export definition**:
A specification of the tables, **Scopes**, and file types for an **Export**.
It belongs to a **Dataset version** and does not describe an existing export file.

### Relationships and time

**Relation**:
A relationship from a **Field** to records in another **Table**.
It can be one-to-one, one-to-many, or many-to-many.

**Loose relation**:
A **Relation** to an object in a **Temporal table** without identifying a
particular version of that object.

**Reverse relation**:
A named view of a **Relation** from the target side, exposing records that refer
back to a record in that **Table**.

**Subresource**:
A related collection of records associated with a parent record through a
back-reference to the parent's **Table**.

**Temporal table**:
A **Table** whose records describe versions of objects over time, with an
identifier for each version and one or more **Temporal dimensions**.

**Temporal dimension**:
A named time range described by start and end **Fields**, such as the period
in which an object is valid.

### Access

**Scope**:
A named access entitlement used in data access rules and to activate
**Profiles**. `OPENBAAR` denotes public access.

**User scope**:
The **Scopes** available to a user for evaluating an **Access policy**,
including the implicit public scope `OPENBAAR`.

**Permission**:
The allowed level of access to a **Dataset**, **Table**, or **Field**, including
any restriction on how a field's value may be shown.

**Profile**:
A named set of **Permissions** for **Datasets**, **Tables**, and **Fields**.
Its activating **Scopes** must all be held by the user.

**Mandatory filter set**:
A group of filters that must be supplied together for profile-based access to a
**Table**. A profile can allow alternative sets.

**Access policy**:
The rules that determine read and filter access from **User scopes**, **Profiles**,
and any required filters.

**Row-level authorisation**:
A rule that determines the visibility of particular **Fields** within a record
from another field's value and the user's **Scopes**.

### Schema changes

**Schema changes**:
Changes to **Schema definitions** over time, including assessing
**Schema compatibility** with previous definitions and existing data.

**Schema compatibility**:
The relationship between previous and incoming **Schema definitions**, describing
whether changes preserve the structural expectations of existing records.

**Breaking schema change**:
A change to a **Schema definition** that is incompatible with its previous
definition or existing data, such as certain changes to an **Identifier** or
**Field** type.

## Exports

This context describes producing data files from **Export definitions**, with
the selected data, access restrictions, and file types.

**Export**:
The production of data files for a **Dataset version**, according to an
**Export definition**.

**Export selection**:
The tables and **Fields** chosen for an **Export**. Explicit table selections
can include **[Nested tables](OPERATIONS-GLOSSARY.md#storage)** or
**[Through tables](OPERATIONS-GLOSSARY.md#storage)**.

**Export file type**:
The data format specified for an **Export**, such as CSV, JSON Lines,
GeoJSON, or GeoPackage.

**Export file**:
A file containing exported data in the specified **Export file type**.
Export files can be packaged together in an archive.
