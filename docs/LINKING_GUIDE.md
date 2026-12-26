# Linking Guide (SeqFrame.link)

Related documents:

- `docs/README.md`: documentation index
- `docs/USER_MODEL.md`: user mental model and usage guidance
- `docs/ARCHITECTURE.md`: system architecture and execution model
- `docs/api.md`: API documentation entry point
- `docs/LINKING_GUIDE.cn.md`: Chinese linking guide

## Overview

`SeqFrame.link()` expresses a foreign-key relationship as a deferred,
prefix-aliased equi-join. It records the join condition and the target's
alias and computes the joined schema up front, but executes nothing until
you materialize the result. This is a lazy join, not a pointer/take
structure and not a cheap per-row navigation.

In short:
- Lazy: no join execution until data access (collect / to_pandas / len / ...)
- Prefix-aliased: target columns become `{alias}_{col}`; source columns keep their names
- All four join types (INNER, LEFT, RIGHT, FULL)
- Transforms return a plain `SeqFrame`, and their rows follow the join

## Quick Start

```python
from seqframe import SeqFrame

orders = SeqFrame.read_csv("orders.csv")          # id, product_id, quantity
products = SeqFrame.read_csv("products.csv")      # product_id, name, price

# Create a link (no join yet, just the condition + schema)
linked = orders.link(
    products,
    on=lambda o, p: o.product_id == p.product_id,
    as_="prod",
)

# View the joined data (executes the join for display)
linked.show()

# Get the lazy joined table as a plain SeqFrame
joined = linked.derive()

# Or execute and cache the result in memory
result = linked.collect()
```

**Output**:
```
| id | product_id | quantity | prod_product_id | prod_name | prod_price |
|----|------------|----------|-----------------|-----------|------------|
| 1  | 101        | 5        | 101             | Widget    | 50         |
| 2  | 102        | 3        | 102             | Gadget    | 75         |
```

### Transforms return a SeqFrame

Every transform on a `LinkedTable` builds the lazy join plan and runs on top
of it, returning a plain `SeqFrame`:

```python
# Filter can reference source columns (original names) and linked
# columns ({alias}_col). Both live in the joined schema.
cheap = linked.filter(lambda r: r.prod_price < 10)   # -> SeqFrame
picked = linked.select("id", "quantity", "prod_name")  # -> SeqFrame
```

Because a transform applies **after** the join, its rows follow the join:
an inner/right/full join drops or adds unmatched rows, and a one-to-many
match fans a source row out to several result rows. A subsequent
`slice`/`filter` sees the joined rows, not the original source rows.

### Using Different Join Types

```python
# INNER (default): only matching rows
inner = orders.link(products, on=..., as_="prod", join_type="inner")

# LEFT: keep all orders, NULLs for unmatched products
left = orders.link(products, on=..., as_="prod", join_type="left")

# RIGHT: keep all products, NULLs for unmatched orders
right = orders.link(products, on=..., as_="prod", join_type="right")

# FULL: keep all rows from both tables
full = orders.link(products, on=..., as_="prod", join_type="full")
```

## Concepts

### link() vs. join()

`link()` and `join()` build the same kind of lazy DataFusion join. They
differ in the column-naming convention and ergonomics:

- **`link()`** namespaces the *whole* target table as `{alias}_col`, which
  keeps chained multi-hop joins unambiguous, and exposes `LinkedTable`
  chaining sugar. Use it for fact-to-dimension enrichment.
- **`join()`** uses Polars-style conflict-only suffixes and returns a
  `SeqFrame` directly. Use it for a one-off relational join.

Neither materializes until the result is consumed.

### Join Condition

Express the join condition as a two-parameter lambda (equality only; use
`&` for composite keys, `|` is not supported):

```python
on=lambda o, p: o.product_id == p.product_id
on=lambda o, p: (o.product_id == p.product_id) & (o.year == p.year)
```

### Column Naming

Linking with alias `"prod"` prefixes every target column:

```python
# orders:   id, product_id, quantity          (kept as-is)
# products: product_id, name, price           (prefixed)
# joined:   id, product_id, quantity,
#           prod_product_id, prod_name, prod_price
```

Reference the prefixed columns in transforms:

```python
linked.filter(lambda r: r.prod_price > 100)
linked.select("id", "quantity", "prod_name")
```

### derive() without arguments, and collect()

- `derive()` without arguments returns the **lazy** joined table as a plain
  `SeqFrame` (no execution). Use it for the `SeqFrame` methods a `LinkedTable`
  lacks, such as `group_by` or `agg`; every other transform here returns a
  `SeqFrame` already.
- `collect()` **executes** the join and returns an in-memory `SeqFrame`
  (same semantics as `SeqFrame.collect`).

The lazy plan is built once and cached, so repeated transforms reuse one
join node.

## Use Cases

### Enriching Orders with Product Details

```python
linked = orders.link(
    products, on=lambda o, p: o.product_id == p.product_id, as_="prod"
)
expensive = linked.filter(lambda r: r.prod_price > 500)  # -> SeqFrame
expensive.show()
```

### Multi-Hop Chaining

A chained `link()` builds on the previous join's real plan, so the next
condition may reference the previous alias's columns:

```python
chained = (
    orders.link(products, on=lambda o, p: o.product_id == p.product_id, as_="prod")
          .link(customers, on=lambda r, c: r.prod_customer_id == c.id, as_="cust")
)
high_value = chained.filter(lambda r: r.prod_price > 100)  # -> SeqFrame
high_value.show()
```

### LEFT Join for Missing Data

```python
linked = orders.link(
    products,
    on=lambda o, p: o.product_id == p.product_id,
    as_="prod",
    join_type="left",  # keep all orders
)
missing = linked.filter(lambda r: r.prod_name.is_null())
missing.show()
```

### Composite Key Join

```python
linked = sales.link(
    pricing,
    on=lambda s, p: (s.year == p.year) & (s.month == p.month) & (s.product_id == p.product_id),
    as_="price",
)
linked.show()
```

## API Reference

### `SeqFrame.link()`

```python
linked = table.link(
    target,              # target table (SeqFrame)
    on,                  # join condition (two-param lambda, equality only)
    as_,                 # alias prefixing every target column (str)
    join_type="inner",   # "inner" | "left" | "right" | "full"
)
```

**Returns**: `LinkedTable`.

### LinkedTable methods

- `collect() -> SeqFrame`: execute the join, return an in-memory SeqFrame.
- `show(n=10)`: display up to `n` joined rows.
- `filter(predicate) -> SeqFrame`: filter over the joined rows.
- `select(*cols) -> SeqFrame`: project columns from the joined table.
- `derive(*args, **kwargs) -> SeqFrame`: add columns (may reference linked columns). Without
  arguments, the lazy joined table itself.
- `sort(*keys, **kwargs) -> SeqFrame`: sort the joined rows.
- `slice(offset, length) -> SeqFrame`: slice the joined rows.
- `distinct(key_fn=None) -> SeqFrame`: deduplicate the joined rows.
- `link(target, on, as_, join_type="inner") -> LinkedTable`: chain another link.

## Troubleshooting

### "Column not found" in the join condition

```
TypeError: Invalid join condition: Column 'id' not found in schema
```

The condition references a column absent from the respective table. Check
`orders.columns` / `products.columns` and fix the lambda.

### "Invalid join_type"

Use only `"inner"`, `"left"`, `"right"`, `"full"` (not `"outer"`).

### Unexpected joined column names

Target columns are prefixed with the alias. Inspect the joined schema:

```python
print(linked.derive().columns)   # id, ..., prod_name, prod_price, ...
```

## Best Practices

1. Let the optimizer push down. Predicate and projection pushdown are the
   query optimizer's job: write the transform you mean and it runs over the
   joined plan. There is no "filter the source first for speed" shortcut
   anymore, because it produced wrong rows for unmatched/fan-out joins.
2. Materialize late. Keep composing on the lazy `SeqFrame` a transform returns,
   and call `collect()` only when you want the result cached in memory.
3. Choose the right join type: INNER for matches only, LEFT to keep all
   source rows, and so on. The join type is baked into the plan, so it
   survives every downstream transform.
4. Reference linked columns by their prefix: `r.prod_price`, not a nested
   `r.prod.price`.

## Summary

`SeqFrame.link()` provides:
- Lazy, prefix-aliased equi-joins
- All four join types (INNER, LEFT, RIGHT, FULL) and composite keys
- Transforms that return a plain `SeqFrame`, with rows following the join
- Multi-hop chaining, where each hop builds on the previous join's real plan
- `derive()` without arguments (lazy) and `collect()` (execute) to leave the LinkedTable surface
