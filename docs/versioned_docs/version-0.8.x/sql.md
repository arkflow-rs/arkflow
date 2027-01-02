---
slug: sql
title: SQL
description: SQL query engine documentation, including comprehensive coverage of data types, operators, query syntax, subqueries, aggregate functions, window functions, and more
sidebar_position: 7
---

# SQL reference

ArkFlow's SQL processor is powered by Apache DataFusion. Use it to filter,
project, aggregate, and reshape columnar batches inside a pipeline — with
window functions for event-time analytics and user-defined functions when
the built-ins are not enough.

<ParamField name="processor.sql.query" type="string" required>
  SQL statement executed against each incoming batch. The batch is registered
  as the table `flow` unless `table_name` overrides it — full semantics on the
  [SQL processor](/docs/components/processors/sql).
</ParamField>

<ParamField name="processor.sql.table_name" type="string" default="flow">
  Table name used to reference the incoming batch inside the query.
</ParamField>

| Section | Contents |
|---------|----------|
| [Data types](./sql/0-data-types.md) | Supported SQL types and their Arrow equivalents. |
| [Operators and literals](./sql/1-operators.md) | Arithmetic, comparison, and logical operators. |
| [SELECT](./sql/2-select.md) | Query syntax, WHERE, GROUP BY, HAVING, ORDER BY, LIMIT. |
| [Subqueries](./sql/4-subqueries.md) | Scalar, IN, and EXISTS subqueries. |
| [Aggregate functions](./sql/5-aggregate_functions.md) | count, sum, avg, and friends. |
| [Window functions](./sql/6-window_functions.md) | OVER clauses, ranking, and analytic functions. |
| [Scalar functions](./sql/7-scalar_functions.md) | The full built-in function catalog. |
| [Special functions](./sql/8-special_functions.md) | Expansion functions such as `unnest`. |
| [UDFs](./sql/9-udf.md) | Registering and calling user-defined functions. |

A `FROM flow` clause refers to the current Arrow batch flowing through the
pipeline (the default table name; override it with the SQL processor's
`table_name` config) — see the [SQL processor](/docs/components/processors/sql) for
configuration and semantics, and the
[recipes](./build/recipes/1-kafka-to-sql.md) for end-to-end usage.
