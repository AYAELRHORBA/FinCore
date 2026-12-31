# dashboard

`fincore_operations.lvdash.json` is the Databricks dashboard, deployed by the bundle. It reads only the
published `gold` schema: eligible payments, reconciliation rate (reconciled / eligible), pending payments,
open overdue exceptions, orphan records, gross, settled and booked volumes, monetary discrepancies, daily
trends, the exception lifecycle and the queue of open exceptions.

An integration test runs every query of the file on a real Gold build.
