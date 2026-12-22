### Fixed

- A change that reached concord after a newer change of the same attribute - notifications out of order, as from
  several broker instances behind a load balancer - was not written: the change detection kept only changes newer
  than the newest it had seen. A change with any `modifiedAt` but the newest is now written; the newest is kept.
