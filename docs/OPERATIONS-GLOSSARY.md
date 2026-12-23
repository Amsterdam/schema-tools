# Operations glossary

This glossary describes catalog management, database storage, and operational
access rights. Dataset meaning, relationships, and domain access rules are defined
in the [domain glossary](DOMAIN-GLOSSARY.md).

## Import

**Catalog**:
The stored descriptions of **[Datasets](DOMAIN-GLOSSARY.md#definitions)**,
**[Profiles](DOMAIN-GLOSSARY.md#access)**,
**[Publishers](DOMAIN-GLOSSARY.md#definitions)**, and
**[Scopes](DOMAIN-GLOSSARY.md#access)** used by an application. It does not contain
**[Dataset](DOMAIN-GLOSSARY.md#definitions)** records or prove that their database
storage exists.

**Catalog snapshot**:
A stored representation of a catalog record's source schema. A dataset snapshot
is the baseline for comparing **Schema imports**; it does not prove that the
corresponding **Database tables** exist.

**Schema import**:
The addition or update of **[Schema definitions](DOMAIN-GLOSSARY.md#definitions)**
in the **Catalog**. Importing definitions is distinct from loading data or creating
database storage.

**Soft deletion**:
Marking **[Dataset](DOMAIN-GLOSSARY.md#definitions)** and
**[Table](DOMAIN-GLOSSARY.md#definitions)** descriptions for later removal while
retaining their metadata and stored data during a grace period.

**Schema restoration**:
Clearing a **Soft deletion** marker from a **Catalog** description. Restoring
metadata does not recreate missing database storage or deleted data.

**Schema removal**:
Permanent removal of a **[Dataset](DOMAIN-GLOSSARY.md#definitions)** from the
**Catalog**, accompanied by cleanup of its database storage and data.

## DB

These terms describe database storage, its management, and database-level access
for **[Datasets](DOMAIN-GLOSSARY.md#definitions)**.

### Storage

**Database table**:
Physical storage for records described by a **[Table](DOMAIN-GLOSSARY.md#definitions)**,
or for a **Nested table** or **Through table**. Multiple
**[Dataset versions](DOMAIN-GLOSSARY.md#definitions)** can share one **Database table**, each major **[Table version](DOMAIN-GLOSSARY.md#definitions)** is reflected in one **Dataset table**.

**Database column**:
A property stored in a **Database table**, representing a
**[Field](DOMAIN-GLOSSARY.md#definitions)** or a storage-specific value. A
**[Field](DOMAIN-GLOSSARY.md#definitions)** can be represented by multiple
**Database columns**.

**Nested table**:
A **Database table** that stores the objects from an array-of-objects
**[Field](DOMAIN-GLOSSARY.md#definitions)**, with a link to their parent record.

**Through table**:
A **Database table** that stores links between records in a
**[Relation](DOMAIN-GLOSSARY.md#relationships-and-time)**, together with any
attributes of those links.

**Database view**:
A named, query-defined representation of data derived from other **Database tables**
or **Database views**.

**Materialized view**:
A **Database view** whose results are stored and updated through refreshes rather
than recomputed on each read.

**Binding**:
The association between a **[Dataset version](DOMAIN-GLOSSARY.md#definitions)**
and the **Database table** storing one of its table projections. Multiple
**Bindings** can refer to the same **Database table**.

**Origin**:
The **[Schema definition](DOMAIN-GLOSSARY.md#definitions)** represented by a
**Database table** or **Database column**. It identifies the authored
**[Table](DOMAIN-GLOSSARY.md#definitions)** and, where applicable, the
**[Field](DOMAIN-GLOSSARY.md#definitions)** from which the storage object derives.

### Table management

**Table creation**:
Establishing a new **Database table** according to a
**[Schema definition](DOMAIN-GLOSSARY.md#definitions)**. Creating storage is
distinct from registering that definition in the **Catalog**.

**Table migration**:
Adapting an existing **Database table** in response to
**[Schema changes](DOMAIN-GLOSSARY.md#schema-changes)**, rather than dropping and
recreating the whole table.

**Table reset**:
Dropping and recreating a **Database table** for a changed definition, discarding
its previous data. Unlike **Truncation**, it replaces the table structure too.

**Database deployment setting**:
A setting on a **[Dataset](DOMAIN-GLOSSARY.md#definitions)** that controls whether
its **Database tables** are eligible for **Table creation**. It does not determine
migration eligibility or prove that storage exists.

### Data management

**Mock data**:
Synthetic records generated according to
**[Schema definitions](DOMAIN-GLOSSARY.md#definitions)** for testing or development.

**Truncation**:
Removal of all records from selected **Database tables** while retaining their
structure.

### Permissions

**Database role**:
A named database identity that receives **Database grants**. It can also inherit
**Database privileges** from other **Database roles**.

**Database privilege**:
An allowed operation on a database object, such as reading or modifying stored
data. Unlike a **[Permission](DOMAIN-GLOSSARY.md#access)**, it does not describe
field-value transformations or required request filters.

**Database grant**:
An assignment of **Database privileges** on a **Database table**, selected
**Database columns**, or an associated identifier sequence to a **Database role**.

**Scope role**:
A **Database role** associated with a **[Scope](DOMAIN-GLOSSARY.md#access)**,
receiving read **Database privileges** derived from
**[Schema definitions](DOMAIN-GLOSSARY.md#definitions)** and
**[Profiles](DOMAIN-GLOSSARY.md#access)**.

**Write role**:
A **[Dataset](DOMAIN-GLOSSARY.md#definitions)**-associated **Database role** with
dataset-wide privileges to read, insert, update, delete, and truncate stored data.

**Filtered role**:
A variant of a **Scope role** that inherits its ordinary privileges and receives
additional **[Profile](DOMAIN-GLOSSARY.md#access)**-based **Database grants** for
access requiring **[Mandatory filter sets](DOMAIN-GLOSSARY.md#access)**.
The application must enforce those filters; the role itself does not.

**Additional grant**:
An explicitly supplied **Database grant**, additional to those derived from
**[Schema definitions](DOMAIN-GLOSSARY.md#definitions)** and
**[Profiles](DOMAIN-GLOSSARY.md#access)**.

**Permission application**:
The process of deriving and applying **Database grants** from
**[Schema definitions](DOMAIN-GLOSSARY.md#definitions)** and
**[Profiles](DOMAIN-GLOSSARY.md#access)**, together with any **Additional grants**.
It can include creating missing **Database roles** and **Grant revocation** before
new privileges are granted.

**Grant revocation**:
Withdrawal of previously assigned **Database privileges**, without deleting the
receiving **Database roles** or stored data.
