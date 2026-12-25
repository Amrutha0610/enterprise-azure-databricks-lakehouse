# Architecture

## Data flow

```mermaid
flowchart LR
    subgraph Sources
        S1[Customers<br/>JSON]
        S2[Products<br/>CSV]
        S3[Orders<br/>JSON]
        S4[Order items<br/>JSON]
    end
    Sources -->|Data Factory copy<br/>or local generator| L[(Landing zone)]
    L --> B[Bronze<br/>raw strings + lineage]
    L -. breaks contract .-> R[ops.rejected_files]
    B -->|change feed| V{Validate}
    V -. invalid rows .-> Q[ops.quarantine]
    V -->|valid| SV[Silver<br/>SCD1 and SCD2]
    SV -->|change feed| G[Gold<br/>daily_sales<br/>product_performance<br/>customer_value]
    G --> C{Reconcile<br/>with Silver}
    C --> U[SQL and BI]
```

Locally, the generator writes the landing zone and Spark runs on one machine. On Azure, Data
Factory fills the landing zone in ADLS Gen2 and starts a Databricks job. The Python code is the
same in both cases; only paths and session settings differ.

## Tables

| Layer | Table | Grain | How it is written |
|---|---|---|---|
| Bronze | `customers`, `products`, `orders`, `order_items` | One row per source row received | Append |
| Silver | `customers` | One row per customer change (SCD Type 2) | Merge on key and sequence |
| Silver | `products`, `orders`, `order_items` | One row per key, latest state (SCD Type 1) | Merge on key |
| Gold | `daily_sales` | Order date, country, category | Replace affected dates |
| Gold | `product_performance` | Order date, product | Replace affected dates |
| Gold | `customer_value` | Customer | Merge affected customers |
| Ops | `watermarks` | Consumer and source table | Merge |
| Ops | `pipeline_runs`, `rule_failures` | Run and step; run and rule | Append |
| Ops | `quarantine`, `rejected_files` | Rejected row; rejected file | Insert if new |

## Design decisions

### Loading each file once
Bronze stores the source file name on every row, and a file is new if Bronze has no row from it.
The data and the evidence that it was loaded are therefore committed together. A separate log of
loaded files could disagree with the table after a crash between the two writes.

The cost is a distinct scan of one column per run. With very many files, Databricks Auto Loader
is the better choice.

### Finding what changed
Each table has Delta's change data feed on. A consumer stores the last version it processed in
`ops.watermarks` and moves it only after its own write succeeds. A crash in between means the same
changes are processed again, which is safe because every write is idempotent. The result is
at-least-once processing with exactly-once effects.

The first read uses the table's snapshot rather than its change feed, so a rebuild still works
after `VACUUM` has removed old change files.

### Ordering events
`change_seq`, the position in the source's own log, decides which event wins. Arrival time and
`updated_at` never do. This makes duplicates and late events harmless:

- **SCD1:** the merge updates a row only if the incoming sequence is higher.
- **Deletes:** the row stays as a tombstone with `is_deleted = true`. Without it, an older update
  arriving after the delete would look like a new row and bring the record back.
- **SCD2:** the validity intervals of an affected customer are rebuilt from all its known
  versions, so a late change is inserted in the middle of the history.

Unchanged versions are kept rather than collapsed. If a customer goes US → US and a late event
reveals GB in between, a collapsed history could no longer be corrected.

### Schema changes
| Change in a source file | Result |
|---|---|
| New column, not in the contract | Added to Bronze and logged. Silver ignores it until it is in the contract. |
| New optional column in the contract | Added to Silver; earlier rows hold NULL. |
| Required column missing | File rejected and recorded. Other files continue. |
| Scalar became nested | File rejected and recorded. |
| Values no longer parse as the type | Rows quarantined. The quality gate stops the run if there are many. |

### Bad data
Every invalid row goes to `ops.quarantine` with its payload and all the reasons it failed. If the
invalid share of a batch exceeds a limit, the run stops before Silver changes, because that points
to a broken feed rather than a few bad rows.

### Refreshing Gold
A change in any Silver table is traced to the orders it touches: a product's new category affects
every date it was sold on, and a late customer change affects that customer's past orders. Only
those dates and customers are recomputed. A test checks that this gives exactly the same tables as
a full rebuild.

`daily_sales` uses the customer's country at the time of the order. `customer_value` uses the
current country and segment. Both use current product attributes.

After each refresh, all three tables must add up to the revenue computed from Silver without
joining customers or products. This catches rows lost or multiplied by a join.

### Performance choices
- Change feeds keep the work proportional to what changed.
- The small products table is broadcast, so joining it needs no shuffle.
- Validated batches and Gold's sales lines are used several times, so they are cached once.
- Adaptive query execution is on.
- `lakehouse maintain` compacts files and Z-orders them by the most filtered column.
- Tables are not partitioned. At this size, daily partitions would create many tiny files.

No benchmark was run, so this project makes no speed claims.

### Personal data
Names and email addresses stop at Bronze. Silver has a SHA-256 hash of the lower-cased email for
matching. An unsalted hash of a guessable value can be reversed by trying candidates, so treat it
as pseudonymous, not anonymous. Bronze and the quarantine contain clear text and need restricted
access.
