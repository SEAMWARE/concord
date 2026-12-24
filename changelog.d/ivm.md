### New

- Incremental views (IVM): the kafka sink's topic into RisingWave, with views kept up to date as concord writes -
  each change once, each attribute instance's value now (by the change's time, so a gap's late fill and a duplicate
  change nothing), each gap and whether it was filled, and two example views. `doc/ivm/risingwave.sql`, tested end to
  end against the broker's entities (`test/e2e-ivm.sh`). ([Incremental views](doc/ivm.md))

### Documentation

- What the records give an IVM engine and what its views do with them: the attribute instance's name, the change's
  time (a deletion's is its `deletedAt`), arrival not change order, duplicates, deletions, gaps. ([Incremental
  views](doc/ivm.md))
