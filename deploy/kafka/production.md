# Production deployment contract

Use Kafka 4.1.2 KRaft on three independent hosts with durable broker/controller storage. Evaluate separate controller hosts for larger deployments. Normal/critical/DLQ topics require RF3, min.insync.replicas=2, unclean.leader.election.enable=false; producer AllISRAcks and idempotence remain enabled. The development provisioning script deliberately uses RF1/ISR1: do not execute it against production. Provision six initial partitions only after testing the busiest site's distribution and capacity; byte retention is per partition, not per topic. 50GiB/partition is a development budget, not evidence of seven-day retention.

The 4.1.2 patch includes the coordinator histogram fix for
[KAFKA-19888](https://issues.apache.org/jira/browse/KAFKA-19888), which caused
offset-commit timeouts with the prior 4.1.0 fixture during BEN-24.

Clients use event-identity keys, distributing a site across partitions; no per-site total order is promised. Audit consumers requiring entity order must define an entity key and sequence before enabling parallel processing. Increasing partitions remaps keys and requires a drain/migration for ordered streams. Disable automatic topic creation and verify effective topic settings after every change. Retention is bounded by BOTH bytes and time. Alert on oldest unfinished age relative to remaining retention and on ISR/quorum health.

Configure TLS/SASL and ACLs separately per receiver, indexer and replay role. Secret material belongs in the deployment secret store. Monitor log disk headroom and controller/broker quorum. Test a broker loss with the actual storage and network; correlated disk/power loss is outside the replication-only guarantee. Maintain an independently protected source/archive recovery path where business audit completeness requires it.
