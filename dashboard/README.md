# dashboard

`fincore_operations.lvdash.json` is the Databricks dashboard, deployed by the bundle. It reads only the
published `gold` schema and has two pages:

- **Overview**: eligible payments, reconciliation rate, gross, settled and booked volumes, monetary
  discrepancies, daily trends and the open exceptions after each run.
- **Exceptions**: open, overdue, orphan and pending counts, reasons, lifecycle and the queue to work on.

An integration test runs every query of the file on a real Gold build.
