### Fixed

- A notification the broker could not deliver while cornus ran (the network, a wrong `--notifyUrl`, a proxy down)
  left a hole in the history with no gap record: the broker does not send it again, and cornus only logged the
  subscription's failure. cornus now opens a gap from its previous subscription check when the subscription's
  `notification.lastFailure` is new (NGSI-LD and NGSIv2).
