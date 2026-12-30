# Confluent's Golang client for Apache Kafka

## v2.x.x

### Fixes
* Bump google.golang.org/grpc to v1.83.2 to fix: GO-2026-4762, GO-2026-6061,
  GO-2026-6348, GO-2026-6441, GO-2026-6443. This also bumps google.golang.org/api
  (used by the GCP KMS driver) from v0.169.0 to v0.264.0 (#1662).
* Bump golang.org/x/net to v0.64.0 to fix: GO-2026-6860, GO-2026-6866 in
  x/net/html, CVE-2026-97047 in x/net/http2, CVE-2026-97044 (#1662).
* Bump golang.org/x/crypto to v0.60.0 to fix: GO-2026-5932 in
  x/crypto/openpgp (#1662).
* Bump go.opentelemetry.io/otel to v1.47.0 to fix: GO-2026-6975 in
  otel/baggage (#1662).
* Raise the `go` directive from 1.26.10 to 1.26.12 so that applications are
  built with a Go toolchain that fixes these standard library issues:
  GO-2026-6859 (CVE-2026-97054), GO-2026-7037 (CVE-2026-97048), GO-2026-7039
  (CVE-2026-97049), GO-2026-7049 (CVE-2026-97053), GO-2026-7051
  (CVE-2026-97044) and GO-2026-7052 (CVE-2026-97047). Users with
  `GOTOOLCHAIN=local` must upgrade to Go 1.26.12 or later.

  **Caution:** Go 1.27.0 to 1.27.4 are also affected, but they satisfy the
  `go 1.26.12` directive, so they are *not* upgraded automatically.
  Applications built with Go 1.27 must use Go 1.27.5 or later.


## v2.16.1

This is a maintenance release:

### Fixes
* Raise the `go` directive from 1.26.0 to 1.26.10 so that applications are
  built with a Go toolchain that rejects the eMudhra intermediate CAs whose
  private keys were compromised (CVE-2026-111943,
  [Go advisory GO-2026-6809](https://pkg.go.dev/vuln/GO-2026-6809)). This
  covers HTTPS connections made by the Schema Registry client and the KMS
  drivers. Users with `GOTOOLCHAIN=auto` (the default) on Go 1.26 will fetch
  Go 1.26.10 transparently; users with `GOTOOLCHAIN=local` must upgrade to
  Go 1.26.10 or later. Kafka broker TLS goes through librdkafka and the
  host's CA store, so it is not affected by this change (#1637).

  **Caution:** Go 1.27.0, 1.27.1 and 1.27.2 are also affected, but they satisfy
  the `go 1.26.10` directive, so they are *not* upgraded automatically.
  Applications built with Go 1.27 must use Go 1.27.3 or later. Patched
  toolchains are 1.26.10+ and 1.27.3+.


confluent-kafka-go is based on librdkafka 2.16.0, see the
[librdkafka 2.16.0 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.16.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.16.0

This is a feature release:

* The serializers and deserializers can now be integrated into the Kafka producer and consumer through the
`SerializingProducer` and `DeserializingConsumer`. The cluster ID is automatically passed to the serde when needed, for example in the `AssociatedNameStrategy` case, and resolved lazily, when the serde looks a subject up, so that creating the producer or the consumer never waits on a broker. It's also possible to get the cluster ID independently, in order to keep the Kafka and Schema Registry client separate (#1583).
This API - `SerializingProducer`, `DeserializingConsumer`, the Kafka serde builders and the `ClusterID` method of `Producer` and `Consumer` - is experimental and subject to change or removal.

### Enhancements
* Add support for saving Azure key version with DEK (#1577)
* Pass context when clients make KEK calls to DEK Registry (#1579)
* Add support for inline validation rules (#1592)
* Add Variant, Decimal, and Timestamp CEL functions (#1595)
* Add `GetAllSubjectsIncludeDeleted` to the Schema Registry client to list
  soft-deleted subjects (#1614)
* Bump golang.org/x/crypto to v0.56.0 to fix: GO-2026-6303, GO-2026-6354,
  GO-2026-6355 in x/crypto/ssh (#1599).
* Note: the golang.org/x/crypto bump pulls in that module's own `go 1.26.0`
  directive, raising this module's `go` directive from 1.25.0 to 1.26.0.
  Users on Go 1.25.x with `GOTOOLCHAIN=auto` (the default since Go 1.21)
  will fetch a 1.26 toolchain transparently; users with `GOTOOLCHAIN=local`
  must upgrade to Go 1.26.0 or later.

### Fixes
* Remove the Schema Registry client's dependency on the CGo-based `kafka`
  package, which broke `CGO_ENABLED=0` builds and pulled in librdkafka just
  to read a version string. The `Confluent-Client-Version` header now
  reports the confluent-kafka-go module version, resolved from build info
  (#1529, #1607)


confluent-kafka-go is based on librdkafka 2.16.0, see the
[librdkafka 2.16.0 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.16.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.15.1

This is a maintenance release:

### Fixes
* Preserve HTTP status on Schema Registry error responses (#1590)
* Fix `Consumer.Close()` hanging indefinitely when the consumer has a fatal
  error (e.g. `FENCED_INSTANCE_ID`). The error returned by
  `rd_kafka_consumer_close_queue()` was being discarded, leaving `Close()`
  polling for a close that was never started (#1588, @nolansherman-spoton)


confluent-kafka-go is based on librdkafka 2.15.1, see the
[librdkafka 2.15.1 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.15.1)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.15.0

This is a feature release:

### Enhancements
* Add support for `ResourceTransactionalID` in AdminClient ACL APIs (#1407)
* Add support for union-of-pools/auto pool mapping for Schema Registry (#1519)

### Fixes
* Handle non-HTTP errors during retries (#1563)
* `ErrMsgTimedOut` is now counted as a timeout error (#1422, @marcoferrer)


## v2.14.2

This is a maintenance release:

### Enhancements
* Add a new Avro package "avrov3" which uses confluent-avro-go, Confluent's
  fork of the now-archived hamba/avro library. avrov3 picks up the upstream
  little-endian decoding fix for floats and doubles (per the Avro spec) and
  hamba bug fixes accumulated since v2.24.1, including correct unwrapping
  of union-typed fields when decoding into map[string]interface{}. The
  existing "avrov2" package remains supported on hamba/avro for backwards
  compatibility; new code should prefer avrov3.
* Note: adopting avrov3 bumps this module's `go` directive from 1.24.3 to
  1.25.0, since `confluent-avro-go/v2 v2.32.0` requires Go 1.25.0+. Users on
  Go 1.24.x with `GOTOOLCHAIN=auto` (the default since Go 1.21) will fetch a
  1.25 toolchain transparently; users with `GOTOOLCHAIN=local` must upgrade
  to Go 1.25.0 or later.
* Note: `confluent-avro-go/v2 v2.32.0` transitively raises the minimum
  versions of several dependencies: `github.com/go-viper/mapstructure/v2`
  (v2.0.0 → v2.5.0), `github.com/klauspost/compress` (v1.17.9 → v1.18.5),
  `github.com/stretchr/testify` (v1.9.0 → v1.11.1), and `golang.org/x/sync`
  (v0.8.0 → v0.20.0).
* Removed integration test dependencies from the kafka module (#1555).
* Bump golang.org/x/net to v0.55.0 to fix: GO-2026-5026 in idna, GO-2026-4918 in HTTP/2 transport (#1555).

### Fixes
* Handle anyOf/allOf in JSON transforms #1539

confluent-kafka-go is based on librdkafka v2.14.2, see the
[librdkafka v2.14.2 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.14.2)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.14.1

This is a maintenance release:

* Bundle prebuilt binaries for linux-s390x (#5365)

confluent-kafka-go is based on librdkafka v2.14.1, see the
[librdkafka v2.14.1 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.14.1)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.14.0

This is a feature release:

### Enhancements
* Add support for Azure User-Assigned Managed Identity (UAMI) authentication in Schema Registry client
* Add AssociatedNameStrategy (#1515)
* Add enableAt to RuleSet (#1530)
* Dereference map ptrs for data quality rules (#1532)

confluent-kafka-go is based on librdkafka v2.14.0, see the
[librdkafka v2.14.0 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.14.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.13.3

This is a maintenance release:

### Fixes
* Allow compatibility with librdkafka 2.13.0+ (#1524)


## v2.13.2

This is a maintenance release:

### Fixes
* Allow Azure KMS key version to be optional (#1503)
* schemaregistry/rules/encryption: fix dropped errors (#1512)
* Update frozen semantics for associations in mock SR client (#1514)

confluent-kafka-go is based on librdkafka v2.13.2, see the
[librdkafka v2.13.2 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.13.2)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.13.0

This is a feature release:

### Enhancements
* Add support for forwarding librdkafka log events to a Go channel in AdminClient (#1448)
* Add support for FIPS 140-3 on Schema Registry operations (#1486)
* Add Schema Registry Associations support with mock client implementation (#1485)
* Add associations example (#1498)
* Handle evolution during field transformation (#1490)
* Add Accept-Version header to Schema Registry requests (#1487)

### Fixes
* Fix support for wrapped Avro unions (#1493)
* Fix Avro bytes serialization (#1487)

confluent-kafka-go is based on librdkafka v2.13.0, see the
[librdkafka v2.13.0 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.13.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.12.0

This is a feature release:

### [KIP-848](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol) – General Availability
Starting with __confluent-kafka-go 2.12.0__, the next generation consumer group rebalance protocol defined in **[KIP-848](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol)** is **production-ready**. Please refer to the following [migration guide](kafka/kip-848-migration-guide.md) for moving from `classic` to `consumer` protocol.

**Note:** The new consumer group protocol defined in [KIP-848](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol) is not enabled by default. There are few contract change associated with the new protocol and might cause breaking changes. `group.protocol` configuration property dictates whether to use the new `consumer` protocol or older `classic` protocol. It defaults to `classic` if not provided.

### Enhancements
* OAuth OIDC method example for Kafka metadata based authentication with
  an Azure IMDS endpoint using an attached managed identity as principal (#1477).

confluent-kafka-go is based on librdkafka v2.12.0, see the
[librdkafka v2.12.0 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.12.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.11.1

This is a maintenance release:

confluent-kafka-go is based on librdkafka v2.11.1, see the
[librdkafka v2.11.1 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.11.1)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.11.0

This is a feature release:

confluent-kafka-go is based on librdkafka v2.11.0, see the
[librdkafka v2.11.0 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.11.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.10.1

This is a maintenance release:

confluent-kafka-go is based on librdkafka v2.10.1, see the
[librdkafka v2.10.1 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.10.1)
for a complete list of changes, enhancements, fixes and upgrade considerations.

### Enhancements

* Support for schema id in header (#1431)
* Use hamba encoder schema function if available (#1440)
 
### Fixes

* Prevent panic when schemaregistry is configured without an auth provider (#1424)
* Fix NPE in CSFLE executor (#1432)


## v2.10.0

This is a feature release:

confluent-kafka-go is based on librdkafka v2.10.0, see the
[librdkafka v2.10.0 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.10.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.

There was no v2.9.0 release.

### Enhancements

* [KIP-848] Group Config is now supported in AlterConfigs, IncrementalAlterConfigs and DescribeConfigs. (#1344)
* [KIP-848] `DescribeConsumerGroups()` now supports KIP-848 introduced `consumer` groups. Two new fields for consumer group type and target assignment have also been added. Type defines whether this group is a `classic` or `consumer` group. Target assignment is only valid for the `consumer` protocol and its defaults to NULL. (#1418).


## v2.8.0

This is a feature release:

confluent-kafka-go is based on librdkafka v2.8.0, see the
[librdkafka v2.8.0 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.8.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.

There was no v2.7.0 release.

### Enhancements

* Add retry logic to RestService for Schema Registry (#1337)
* Add ability to override disable flag and actions on a rule (#1356)
* Add AWS AssumeRole support to AWS KMS (#1359)
* Add support for comma-separated URLs (#1364)
 
### Fixes

* Add deleted query param when looking up schema under subject (#1340)
* For Protobuf, copy the result into the target if necessary (#1347)
* Don't register maps as native types in CEL rules (#1348)
* Lookup local secret from env if needed (#1349)
* Ensure different key ids use different client instances (#1352)
* Fix handling of nested maps for Avro and JSON Schema (#1355)
* Ensure algorithm query param is passed for CSFLE (#1373)


## v2.6.1

This is a maintenance release:

confluent-kafka-go is based on librdkafka v2.6.1, see the
[librdkafka v2.6.1 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.6.1)
for a complete list of changes, enhancements, fixes and upgrade considerations.

### Fixes

* Minor optimization to reduce schema ID lookups (#1318).
* Support transforming maps in Data Contract rules (#1324).
* Minor optimization to not derive schema when using existing schema (#1327).


## v2.6.0

This is a feature release:

 * [KIP-848 EA](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol): Admin API for listing consumer groups now has an optional filter to return only groups of given types (#1267).
 * [KIP-460](https://cwiki.apache.org/confluence/display/KAFKA/KIP-460%3A+Admin+Leader+Election+RPC) Admin Leader Election RPC (#1311)

confluent-kafka-go is based on librdkafka v2.6.0, see the
[librdkafka v2.6.0 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.6.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.5.4

v2.5.4 is a maintenance release with the following fixes and enhancements:

### Fixes

* Upgrade azidentity library to 1.6.0
* Upgrade vault library to 1.15.0
* Handle primitives in avrov2 library
* Allow RuleRegistry to be set in serdes

confluent-kafka-go is based on librdkafka v2.5.3, see the
[librdkafka v2.5.3 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.5.3)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.5.3

v2.5.3 is a maintenance release with the following fixes and enhancements:

### Fixes

* Properly handle 409 conflicts when registering KEKs/DEKs
* Run rule actions when a rule condition fails
* Include deleted schemas when getting schemas by subject and version
* Handle signed ints when transforming Protobuf payloads
* Use correct URL when calling DEK Registry to retrieve a DEK by version
* Upgrade Hamba Avro library to 2.24.0
* Perform Avro schema resolution in the Avro deserializer if necessary
* Add some missing APIs to the Schema Registry client

confluent-kafka-go is based on librdkafka v2.5.3, see the
[librdkafka v2.5.3 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.5.3)
for a complete list of changes, enhancements, fixes and upgrade considerations.

There were no v2.5.1 or v2.5.2 releases.


# v2.5.0

> [!WARNING]
This version has introduced a regression in which an assert is triggered during **PushTelemetry** call. This happens when no metric is matched on the client side among those requested by broker subscription.
>
> You won't face any problem if:
> * Broker doesn't support [KIP-714](https://cwiki.apache.org/confluence/display/KAFKA/KIP-714%3A+Client+metrics+and+observability).
> * [KIP-714](https://cwiki.apache.org/confluence/display/KAFKA/KIP-714%3A+Client+metrics+and+observability) feature is disabled on the broker side.
> * [KIP-714](https://cwiki.apache.org/confluence/display/KAFKA/KIP-714%3A+Client+metrics+and+observability) feature is disabled on the client side. This is enabled by default. Set configuration `enable.metrics.push` to `false`.
> * If [KIP-714](https://cwiki.apache.org/confluence/display/KAFKA/KIP-714%3A+Client+metrics+and+observability) is enabled on the broker side and there is no subscription configured there.
> * If [KIP-714](https://cwiki.apache.org/confluence/display/KAFKA/KIP-714%3A+Client+metrics+and+observability) is enabled on the broker side with subscriptions that match the [KIP-714](https://cwiki.apache.org/confluence/display/KAFKA/KIP-714%3A+Client+metrics+and+observability) metrics defined on the client.
>
> Having said this, we strongly recommend using `v2.5.3` and above to not face this regression at all.

This is a feature release.

 * Adds an AdminAPI `DeleteRecords()` (#1141, @PratRanj07).
 * Add support for metadata and ruleSet in the schema registry client, which together support data
contracts.
 * Add a new Avro package "avrov2" which uses the Avro hamba library.  The old package "avro" uses
Avro libraries which are no longer maintained and should not be used in new code.
 * Move rest service for schema registry client into internal package for use by both the SR client
and the DEK Registry client.
 * Add support for CSFLE (client-side field-level encryption) for AWS, Azure, GCP, and HashiCorp
Vault.  See the encryption examples in the examples directory.
 * Add support for CEL, CEL_FIELD, and JSONata rules.


## Fixes

 * Issues: #965
   Windows builds are linked to `libssp` in addition to other libraries, since
   the bundled zstd and zlib are built with `-fstack-protector`, and not linking
   causes build failures.
   Happening since 2.0.0 (#1184).

confluent-kafka-go is based on librdkafka v2.5.0, see the
[librdkafka v2.5.0 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.5.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


# v2.4.0

This is a feature release.

 * [KIP-848](https://cwiki.apache.org/confluence/display/KAFKA/KIP-848%3A+The+Next+Generation+of+the+Consumer+Rebalance+Protocol):
   Integration tests running with the new consumer group protocol. The feature is an **Early Access**: not production ready (#1185).
 * Allow custom http.Client to be passed to schema registry client (#1099)
 * Cache schemas when setting `UseLatestVersion=true` (#1100)
 * Add `CacheLatestTtlSecs` to allow expiration of latest schemas (#1106)
 * Cache parsed file descriptors in Protobuf deserializer (#1128)
 * Add `CacheSchemas` option to Protobuf serializer (#1151)
 * Add `tags` field to Confluent metadata (#1131)

## Fixes

 * The version of Go in go.mod has been changed from 1.17 to 1.21.
   This is necessary to update test dependencies with security vulnerabilities.
   Code using the library will still work with Go 1.17.
   (#1136, @rzeijde).
 * Fix JSON validation during serialization (#1101)
 * Fix counter in mock schema registry client (#1170)

confluent-kafka-go is based on librdkafka v2.4.0, see the
[librdkafka v2.4.0 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.4.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.

# v2.3.0

This is a feature release.

 * Adds support for AdminAPI `DescribeCluster()` and `DescribeTopics()`
   (#964, @jainruchir).
 * [KIP-430](https://cwiki.apache.org/confluence/display/KAFKA/KIP-430+-+Return+Authorized+Operations+in+Describe+Responses):
   Return authorized operations in Describe Responses.
   (#964, @jainruchir).
 * Adds `Rack` to the `Node` type, so AdminAPI calls can expose racks for brokers
   (currently, all Describe Responses) (#964, @jainruchir).
 * [KIP-396](https://cwiki.apache.org/confluence/pages/viewpage.action?pageId=97551484): completed the implementation with
   the addition of ListOffsets (#1029).
 * Adds cache for Schema Registry client's `GetSchemaMetadata` (#1042).
 * MockCluster can now be shutdown and started again to test broker
   availability problems (#998, @kkoehler).
 * Adds `CreateTopic` method to the MockCluster. (#1047, @mimikwang).
 * Honor `HTTPS_PROXY` environment variable, if set, for the Schema Registry
   client (#1065, @finncolman).
 * [KIP-516](https://cwiki.apache.org/confluence/display/KAFKA/KIP-516%3A+Topic+Identifiers):
   Partial support of topic identifiers. Topic identifiers in metadata response
   are available through the new `DescribeTopics` function (#1068).

## Fixes

 * Fixes a bug in the mock schema registry client where the wrong ID was being
   returned for pre-registered schema (#971, @srlk).
 * The minimum version of Go supported has been changed from 1.16 to 1.17
   (#1074).
 * Fixes an issue where `testing` was being imported by a non-test file,
   testhelpers.go. (#1049, @dmlambea).
 * Fixes the optional `Coordinator` field in `ConsumerGroupDescription` in case
   it's not known. It now contains a `Node` with ID -1 in that case.
   Avoids a C segmentation fault.
 * Fixes an issue with `Producer.Flush`. It was waiting for
   `queue.buffering.max.ms` while flushing (#1013).
 * Fixes an issue where consumer methods would not be allowed to run while the
   consumer was closing, and during the final partition revoke (#1073).

confluent-kafka-go is based on librdkafka v2.3.0, see the
[librdkafka v2.3.0 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.3.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


# v2.2.0

This is a feature release.

 * [KIP-339](https://cwiki.apache.org/confluence/display/KAFKA/KIP-339%3A+Create+a+new+IncrementalAlterConfigs+API)
   IncrementalAlterConfigs API (#945).
 * [KIP-554](https://cwiki.apache.org/confluence/display/KAFKA/KIP-554%3A+Add+Broker-side+SCRAM+Config+API):
   User SASL/SCRAM credentials alteration and description (#1004).

## Fixes

 * Fixes a nil pointer bug in the protobuf `Serializer.Serialize()`, caused due to
   an unchecked error (#997, @baganokodo2022).
 * Fixes incorrect protofbuf FileDescriptor references (#989, @Mrmann87).
 * Allow fetching all partition offsets for a consumer group by passing a
   `nil` slice in `AdminClient.ListConsumerGroupOffsets`, when earlier it
   was not processing that correctly (#985, @alexandredantas).
 * Deprecate m.LeaderEpoch in favor of m.TopicPartition.LeaderEpoch (#1012).

confluent-kafka-go is based on librdkafka v2.2.0, see the
[librdkafka v2.2.0 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.2.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.1.1

This is a maintenance release.

It is strongly recommended to update to v2.1.1 if v2.1.0 is being used, as it
fixes a critical issue in the consumer (#980).

confluent-kafka-go is based on librdkafka v2.1.1, see the
[librdkafka v2.1.1 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.1.1)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.1.0

This is a feature release:

 * Added Consumer `SeekPartitions()` method to seek multiple partitions at
   once and deprecated `Seek()` (#940).
 * [KIP-320](https://cwiki.apache.org/confluence/display/KAFKA/KIP-320%3A+Allow+fetchers+to+detect+and+handle+log+truncation):
   add offset leader epoch to the TopicPartition \
   and Message structs (#968).
 * The minimum version of Go supported has been changed from 1.14 to 1.16
   (#973).
 * Add validation on the Producer, the Consumer and the AdminClient to prevent
   panic when they are used after close (#901).
 * Fix bug causing schema-registry URL with existing path to not be parsed
   correctly (#950).
 * Support for Offset types on `Offset.Set()` (#962, @jdockerty).
 * Added example for using [rebalance callback with manual commit](examples/consumer_rebalance_example).


confluent-kafka-go is based on librdkafka v2.1.0, see the
[librdkafka v2.1.0 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.1.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v2.0.2

This is a feature release:

 * Added SetSaslCredentials. This new method (on the Producer, Consumer, and
   AdminClient) allows modifying the stored SASL PLAIN/SCRAM credentials that
   will be used for subsequent (new) connections to a broker.
 * Channel based producer (Producer `ProduceChannel()`) and channel based
   consumer (Consumer `Events()`) are deprecated.
 * Added `IsTimeout()` on Error type. This is a convenience method that checks
   if the error is due to a timeout.
 * The timeout parameter on `Seek()` is now ignored and an infinite timeout is
   used, the method will block until the fetcher state is updated (typically
   within microseconds).
 * The minimum version of Go supported has been changed from 1.11 to 1.14.
 * [KIP-222](https://cwiki.apache.org/confluence/display/KAFKA/KIP-222+-+Add+Consumer+Group+operations+to+Admin+API)
   Add Consumer Group operations to Admin API.
 * [KIP-518](https://cwiki.apache.org/confluence/display/KAFKA/KIP-518%3A+Allow+listing+consumer+groups+per+state)
   Allow listing consumer groups per state.
 * [KIP-396](https://cwiki.apache.org/confluence/pages/viewpage.action?pageId=97551484)
   Partially implemented: support for AlterConsumerGroupOffsets.
 * As result of the above KIPs, added (#923)
   - `ListConsumerGroups` Admin operation. Supports listing by state.
   - `DescribeConsumerGroups` Admin operation. Supports multiple groups.
   - `DeleteConsumerGroups` Admin operation. Supports multiple groups (@vsantwana).
   - `ListConsumerGroupOffsets` Admin operation. Currently, only supports
      1 group with multiple partitions. Supports the `requireStable` option.
   - `AlterConsumerGroupOffsets` Admin operation. Currently, only supports
      1 group with multiple offsets.
  * Added `SetRoundtripDuration` to the mock broker for setting RTT delay for
    a given mock broker (@kkoehler, #892).
  * Built-in support for Linux/ arm64. (#933).

### Fixes

  * The `SpecificDeserializer.Deserialize` method was not returning its result
    result correctly, and was hence unusable. The return has been fixed (#849).
  * The schema ID to use during serialization, specified in `SerializerConfig`,
    was ignored. It is now used as expected (@perdue, #870).
  * Creating a new schema registry client with an SSL CA Certificate led to a
    panic. This was due to a `nil` pointer, fixed with proper initialization
    (@HansK-p, @ju-popov, #878).

### Upgrade considerations

  * OpenSSL 3.0.x upgrade in librdkafka requires a major version bump, as some legacy
    ciphers need to be explicitly configured to continue working, but it is highly
    recommended **not** to use them.
    The rest of the API remains backward compatible, see the librdkafka release notes
    below for details.
  * As required by the Go module system, a suffix with the new major version has been
    added to the module name, and package imports must reflect this change.


confluent-kafka-go is based on librdkafka v2.0.2, see the
[librdkafka v2.0.0 release notes](https://github.com/confluentinc/librdkafka/releases/tag/v2.0.0)
and later ones for a complete list of changes, enhancements, fixes and upgrade considerations.


**Note**: There were no confluent-kafka-go v2.0.0 or v2.0.1 releases.


## v1.9.2

This is a maintenance release:

 * Bundles librdkafka v1.9.2.
 * [Example](examples/docker_aws_lambda_example) for using go clients with AWS lambda (@jliunyu, #823).
 * OAUTHBEARER unsecured [producer](examples/oauthbearer_producer_example), [consumer](examples/oauthbearer_consumer_example) and [OIDC](examples/oauthbearer_oidc_example) examples.


confluent-kafka-go is based on librdkafka v1.9.2, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v1.9.2)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v1.9.1

This is a feature release:

 * Schema Registry support for Avro [Generic](examples/avro_generic_producer_example) and [Specific](examples/avro_specific_producer_example), [Protocol Buffers](examples/protobuf_producer_example) and [JSON Schema](examples/json_producer_example). (@rayokota, #776).
 * Built-in support for Mac OSX M1 / arm64. (#818).


confluent-kafka-go is based on librdkafka v1.9.1, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v1.9.1)
for a complete list of changes, enhancements, fixes and upgrade considerations.



## v1.9.0

This is a feature release:

 * OAUTHBEARER OIDC support
 * KIP-140 Admin API ACL support
 * Added MockCluster for functional testing of applications without the need
   for a real Kafka cluster (by @SourceFellows and @kkoehler, #729).
   See [examples/mock_cluster](examples/mock_cluster).


### Fixes

 * Fix Rebalance events behavior for static membership (@jliunyu, #757,
   #798).
 * Fix consumer close taking 10 seconds when there's no rebalance
   needed (@jliunyu, #757).

confluent-kafka-go is based on librdkafka v1.9.0, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v1.9.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.


## v1.8.2

This is a maintenance release:

 * Bundles librdkafka v1.8.2
 * Check termination channel while reading delivery reports (by @zjj)
 * Added convenience method Consumer.StoreMessage() (@finncolman, #676)


confluent-kafka-go is based on librdkafka v1.8.2, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v1.8.2)
for a complete list of changes, enhancements, fixes and upgrade considerations.


**Note**: There were no confluent-kafka-go v1.8.0 and v1.8.1 releases.


## v1.7.0

### Enhancements

 * Experimental Windows support (by @neptoess).
 * The produced message headers are now available in the delivery report
   `Message.Headers` if the Producer's `go.delivery.report.fields`
   configuration property is set to include `headers`, e.g.:
   `"go.delivery.report.fields": "key,value,headers"`
   This comes at a performance cost and are thus disabled by default.


### Fixes

* AdminClient.CreateTopics() previously did not accept default value(-1) of
  ReplicationFactor without specifying an explicit ReplicaAssignment, this is
  now fixed.

confluent-kafka-go is based on librdkafka v1.7.0, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v1.7.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.



## v1.6.1

v1.6.1 is a feature release:

 * KIP-429: Incremental consumer rebalancing - see [cooperative_consumer_example.go](examples/cooperative_consumer_example/cooperative_consumer_example.go)
   for an example how to use the new incremental rebalancing consumer.
 * KIP-480: Sticky producer partitioner - increase throughput and decrease
   latency by sticking to a single random partition for some time.
 * KIP-447: Scalable transactional producer - a single transaction producer can
   now be used for multiple input partitions.

confluent-kafka-go is based on and bundles librdkafka v1.6.1, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v1.6.0)
for a complete list of changes, enhancements, fixes and upgrade considerations.

### Enhancements

 * `go.delivery.report.fields=all,key,value,none` can now be used to
   avoid copying message key and/or value to the delivery report, improving
   performance in high-throughput applications (by @kevinconaway).


### Fixes

 * Consumer.Close() previously did not trigger the final RevokePartitions
   callback, this is now fixed.



## v1.5.2

v1.5.2 is a maintenance release with the following fixes and enhancements:

 - Bundles librdkafka v1.5.2 - see release notes for all enhancements and fixes.
 - Documentation fixes

confluent-kafka-go is based on librdkafka v1.5.2, see the
[librdkafka release notes](https://github.com/confluentinc/librdkafka/releases/tag/v1.5.2)
for a complete list of changes, enhancements, fixes and upgrade considerations.

