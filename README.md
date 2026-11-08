# Ripple Views

Ripple Views maintains materialized views of source data by propagating the impact of incoming changes through affected entities and scheduling view refreshes.

**Ripple** names the rippling effect of changes through those entities. **Views** names the derived representations the system keeps up to date.

## Design documentation

The authoritative system documentation lives in `docs/`:

- [System design, time coverage, and invariants](docs/design.md)
- [Data model, storage, and recovery](docs/data-model.md)
- [Partitioning and cooperative reassignment](docs/partitioing.md)

In-progress design work and supporting examples live in `specs/` and are to be
consolidated into `docs/`. They are not authoritative:

- [Domain vocabulary](CONTEXT.md)
- [Design requirements](specs/design-spec.md)
- [Engine architecture](specs/engine-spec.md)
- [Storage and task journal contract](specs/storage-requirements.md)
- [Example entities and views](specs/example-model.md)
- [Price change execution example](specs/price-flow-example.md)
