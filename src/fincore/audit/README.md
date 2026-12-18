# audit

Helpers that write run, batch, stage-metric and data-quality records to the `audit` schema
created by `notebooks/01_bootstrap.py`. Counts follow the identity
`received = accepted + rejected + deduplicated` for every stage and batch.
