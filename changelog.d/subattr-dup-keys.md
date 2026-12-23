### Fixed

- A name given twice in one object of a sub-attribute (or of an NGSIv2 metadata) is written once, the first
  occurrence, in `subAttrs`. coraine's history holds sub-attributes with a second `createdAt`/`modifiedAt` pair; the
  first is the original time. ([Records](doc/records.md))
