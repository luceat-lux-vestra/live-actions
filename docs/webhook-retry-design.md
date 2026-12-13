# Persisted webhook retry eligibility

Transient persisted delivery failures defer eligibility for 30 seconds without discarding the payload or changing native/receipt timestamps. Both scheduled and shutdown replay skip not-yet-eligible rows. They remain pending across restarts. Permanent errors are marked failed. Later persisted workflow events for the same ordering key do not pass an earlier deferred event, including within a current replay batch; unrelated keys and immutable external evidence remain eligible. The existing live ingest fast path is unchanged, and this is not a new delivery guarantee.

The additive migration introduces retry_after_ms and indexes the normalized receipt-age and retry-eligibility predicates. The age query explicitly chooses the normalized age index, while grouped replay keeps its own query plan. Large eligible backlogs can still require sorting.

This follow-up is stacked on the external evidence dashboard branch to keep the transient external-check replay regression test with the shared queue fix. Native workflow attempt handling and classification of malformed workflow payloads as permanent are delivered in the separate workflow lifecycle contribution. The final combined upstream tree must include both contributions.
