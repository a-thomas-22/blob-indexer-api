# Changelog

## [0.23.2](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.23.1...blob-indexer-api-v0.23.2) (2026-12-26)


### Bug Fixes

* **indexer:** close the relabeling gaps left after 0.23.1 ([#387](https://github.com/a-thomas-22/blob-indexer-api/issues/387)) ([06d913c](https://github.com/a-thomas-22/blob-indexer-api/commit/06d913c87972a0fc04f011599770085c3bd8627a))

## [0.23.1](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.23.0...blob-indexer-api-v0.23.1) (2026-12-26)


### Bug Fixes

* **indexer:** make batched relabeling cheaper and close its races ([#385](https://github.com/a-thomas-22/blob-indexer-api/issues/385)) ([34b502e](https://github.com/a-thomas-22/blob-indexer-api/commit/34b502e722f1500e5862c8124226618eb0c9c921))
* **indexer:** relabel blobs in small transactions when attributions change ([#383](https://github.com/a-thomas-22/blob-indexer-api/issues/383)) ([f7720a9](https://github.com/a-thomas-22/blob-indexer-api/commit/f7720a9fcbf8b239b8101b4eed9e3b1a5ce075db))

## [0.23.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.22.0...blob-indexer-api-v0.23.0) (2026-12-24)


### Features

* **indexer:** backfill missing versioned hashes and audit those blobs ([#380](https://github.com/a-thomas-22/blob-indexer-api/issues/380)) ([f1e582c](https://github.com/a-thomas-22/blob-indexer-api/commit/f1e582c1fc798c2e8bd6d4711423bd0fb6d27c91))

## [0.22.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.21.2...blob-indexer-api-v0.22.0) (2026-12-23)


### Features

* **indexer:** audit the blob archive for missing blobs ([#377](https://github.com/a-thomas-22/blob-indexer-api/issues/377)) ([caa44cf](https://github.com/a-thomas-22/blob-indexer-api/commit/caa44cff60d419b669d79b292fc02336f3fdafc0))

## [0.21.2](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.21.1...blob-indexer-api-v0.21.2) (2026-12-19)


### Bug Fixes

* **api:** keep builder windows linear when planner statistics go stale ([#357](https://github.com/a-thomas-22/blob-indexer-api/issues/357)) ([1c9d341](https://github.com/a-thomas-22/blob-indexer-api/commit/1c9d3414e9435f6feaae7b0f004cc86a42765103))
* **build:** bump Go to 1.26.12 and otel to 1.47.0 to clear govulncheck ([#372](https://github.com/a-thomas-22/blob-indexer-api/issues/372)) ([48d07ab](https://github.com/a-thomas-22/blob-indexer-api/commit/48d07ab451d35a39f5c950dfb5fbddfb5e26b897))
* **deps:** bump golang.org/x/net to v0.65.0 to clear Trivy image scan ([#375](https://github.com/a-thomas-22/blob-indexer-api/issues/375)) ([4b6db25](https://github.com/a-thomas-22/blob-indexer-api/commit/4b6db2563cbdfe34f7cfbc15847b82cb159263a8))


### Dependencies

* bump github.com/ethereum/go-ethereum from 1.17.5 to 1.17.11 ([#368](https://github.com/a-thomas-22/blob-indexer-api/issues/368)) ([f8c66a9](https://github.com/a-thomas-22/blob-indexer-api/commit/f8c66a96658fde8a5ef343af8261c483f5763e35))
* bump github.com/go-chi/chi/v5 from 5.3.2 to 5.5.0 ([#363](https://github.com/a-thomas-22/blob-indexer-api/issues/363)) ([7025c3b](https://github.com/a-thomas-22/blob-indexer-api/commit/7025c3bce6b3b3c7c48e644d4d031fd0616803cc))
* bump github.com/modelcontextprotocol/go-sdk from 1.8.0 to 1.9.1 ([#371](https://github.com/a-thomas-22/blob-indexer-api/issues/371)) ([2d89aa9](https://github.com/a-thomas-22/blob-indexer-api/commit/2d89aa9b1648f2b16b9bbaf52690c260d8f1c486))
* bump github.com/prometheus/client_golang from 1.24.1 to 1.25.0 ([#374](https://github.com/a-thomas-22/blob-indexer-api/issues/374)) ([55f4354](https://github.com/a-thomas-22/blob-indexer-api/commit/55f435475dda7ef200f83dbbff046ca6f474f0c4))
* bump golang.org/x/sync from 0.23.0 to 0.25.0 ([#366](https://github.com/a-thomas-22/blob-indexer-api/issues/366)) ([1a3f046](https://github.com/a-thomas-22/blob-indexer-api/commit/1a3f046998ee7ee183a49eee641c824ca348c964))
* bump helm/kind-action from 1.15.0 to 1.15.2 ([#367](https://github.com/a-thomas-22/blob-indexer-api/issues/367)) ([32013eb](https://github.com/a-thomas-22/blob-indexer-api/commit/32013eb26887ee39552ce05a98fd8c4fe1096337))

## [0.21.1](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.21.0...blob-indexer-api-v0.21.1) (2026-09-20)


### Bug Fixes

* **indexer:** keep pending-pool snapshots honest across out-of-order block commits ([#352](https://github.com/a-thomas-22/blob-indexer-api/issues/352)) ([69320e0](https://github.com/a-thomas-22/blob-indexer-api/commit/69320e0cea8e2d45803fc8b46f4ce405034516b8))

## [0.21.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.20.0...blob-indexer-api-v0.21.0) (2026-09-20)


### Features

* **api:** attach builder attribution to /blob/pricing recent blocks ([#347](https://github.com/a-thomas-22/blob-indexer-api/issues/347)) ([893c652](https://github.com/a-thomas-22/blob-indexer-api/commit/893c65249e55887e05c1b40be2f7464386566253))


### Bug Fixes

* keep builder endpoints under the 5s budget at 7d and 30d windows ([#350](https://github.com/a-thomas-22/blob-indexer-api/issues/350)) ([6577388](https://github.com/a-thomas-22/blob-indexer-api/commit/65773881a3bfaa1619afc82cbc2c340caada988e))


### Performance Improvements

* **indexer:** run the block builder backfill newest first ([#349](https://github.com/a-thomas-22/blob-indexer-api/issues/349)) ([e84e083](https://github.com/a-thomas-22/blob-indexer-api/commit/e84e0831d99e7d947a0f1749fe44e5be96a05e17))

## [0.20.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.19.0...blob-indexer-api-v0.20.0) (2026-09-20)


### Features

* blob inclusion timeline route ([#342](https://github.com/a-thomas-22/blob-indexer-api/issues/342)) ([e855ab6](https://github.com/a-thomas-22/blob-indexer-api/commit/e855ab6204674fea57cbe016ee3177faa47e28de))


### Bug Fixes

* **api:** inline builder range bounds so blobs stays on its timestamp index ([#341](https://github.com/a-thomas-22/blob-indexer-api/issues/341)) ([ba0f477](https://github.com/a-thomas-22/blob-indexer-api/commit/ba0f4774a927c698b09de3fbf7951d9f2c646427))
* **api:** inline chart range bounds so blobs stays on its timestamp indexes ([#343](https://github.com/a-thomas-22/blob-indexer-api/issues/343)) ([8bfd6ca](https://github.com/a-thomas-22/blob-indexer-api/commit/8bfd6ca48270161ca98fd3e46cb79f7b58f59fe9))


### Performance Improvements

* **api:** bound the builder block_metrics join by timestamp, correct index docs ([#345](https://github.com/a-thomas-22/blob-indexer-api/issues/345)) ([de3e25e](https://github.com/a-thomas-22/blob-indexer-api/commit/de3e25e12e6989be5a94be139b07c3516fe79a53))

## [0.19.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.18.0...blob-indexer-api-v0.19.0) (2026-09-20)


### Features

* block builder attribution, inclusion timing and builder stats API ([#338](https://github.com/a-thomas-22/blob-indexer-api/issues/338)) ([b4f7cb4](https://github.com/a-thomas-22/blob-indexer-api/commit/b4f7cb4ad01f9f8e83fd1a7a7564d305d07e8ea9))


### Dependencies

* bump github.com/golang-migrate/migrate/v4 from 4.19.1 to 4.20.1 ([#337](https://github.com/a-thomas-22/blob-indexer-api/issues/337)) ([dd8e0b4](https://github.com/a-thomas-22/blob-indexer-api/commit/dd8e0b4be306648f3a5a09cc65de1f80608d8d32))
* bump github.com/modelcontextprotocol/go-sdk from 1.7.0 to 1.8.0 ([#334](https://github.com/a-thomas-22/blob-indexer-api/issues/334)) ([590ebb4](https://github.com/a-thomas-22/blob-indexer-api/commit/590ebb483f271781866538471eacf70eccc10bd9))
* bump golang.org/x/sync from 0.22.0 to 0.23.0 ([#336](https://github.com/a-thomas-22/blob-indexer-api/issues/336)) ([df799c4](https://github.com/a-thomas-22/blob-indexer-api/commit/df799c48d58684e0b9578922440d89188c4fb859))
* bump golang.org/x/time from 0.15.0 to 0.16.0 ([#335](https://github.com/a-thomas-22/blob-indexer-api/issues/335)) ([4de827d](https://github.com/a-thomas-22/blob-indexer-api/commit/4de827da96d4aa3a93734efafa08339e357de079))
* bump helm/kind-action from 1.14.0 to 1.15.0 ([#333](https://github.com/a-thomas-22/blob-indexer-api/issues/333)) ([148daee](https://github.com/a-thomas-22/blob-indexer-api/commit/148daee000f9b4b0d2c164c7bf0bd392fad0d46d))

## [0.18.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.17.0...blob-indexer-api-v0.18.0) (2026-09-07)


### Features

* add permissioned MCP endpoint for blob market queries ([#331](https://github.com/a-thomas-22/blob-indexer-api/issues/331)) ([9bc2ad9](https://github.com/a-thomas-22/blob-indexer-api/commit/9bc2ad9597a856348f68cdb20a2f88a39f76970b))

## [0.17.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.16.0...blob-indexer-api-v0.17.0) (2026-09-05)


### Features

* **api:** record blob transaction priority fees and add blob-tips chart ([#327](https://github.com/a-thomas-22/blob-indexer-api/issues/327)) ([d9b737f](https://github.com/a-thomas-22/blob-indexer-api/commit/d9b737fdc466f3bb1913c41b25ae0b158559e000))


### Dependencies

* bump github.com/go-chi/chi/v5 from 5.3.1 to 5.3.2 ([#325](https://github.com/a-thomas-22/blob-indexer-api/issues/325)) ([bd9748a](https://github.com/a-thomas-22/blob-indexer-api/commit/bd9748a83b5f3f356f719a735962620747bbc040))
* bump golang from 1.26-alpine to 1.27-alpine ([#326](https://github.com/a-thomas-22/blob-indexer-api/issues/326)) ([456c2bc](https://github.com/a-thomas-22/blob-indexer-api/commit/456c2bc991c97ade811b77b53998086918a0f256))

## [0.16.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.15.0...blob-indexer-api-v0.16.0) (2026-08-10)


### Features

* **api:** add entity-grouped mode to /users via group=entity ([#319](https://github.com/a-thomas-22/blob-indexer-api/issues/319)) ([c44ce2f](https://github.com/a-thomas-22/blob-indexer-api/commit/c44ce2fa49af4cecb12ed44293cf719ba221e96e))
* **api:** add GET /entities/{key} and entity-filtered blob listings ([#321](https://github.com/a-thomas-22/blob-indexer-api/issues/321)) ([7aa2455](https://github.com/a-thomas-22/blob-indexer-api/commit/7aa2455ec57f7b6c691cd9a3c2a020aa18d7cd01))


### Bug Fixes

* **api:** include retired senders in /search rollup match addresses ([#320](https://github.com/a-thomas-22/blob-indexer-api/issues/320)) ([4d1df60](https://github.com/a-thomas-22/blob-indexer-api/commit/4d1df60fd6e85e57b3f5ff02466889db0c52f53c))
* **attribution:** reconcile blob_users when a blob-list claim expires ([#323](https://github.com/a-thomas-22/blob-indexer-api/issues/323)) ([13fb4ed](https://github.com/a-thomas-22/blob-indexer-api/commit/13fb4ed1c74f024f7783825fdcb93f2b39e3cb28))

## [0.15.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.14.0...blob-indexer-api-v0.15.0) (2026-08-03)


### Features

* **api:** add GET /api/v1/records historical leaderboards ([#316](https://github.com/a-thomas-22/blob-indexer-api/issues/316)) ([0370814](https://github.com/a-thomas-22/blob-indexer-api/commit/0370814aa8d60081782ece212ec410a3bba3add9))


### Dependencies

* bump github.com/ethereum/go-ethereum from 1.17.4 to 1.17.5 ([#309](https://github.com/a-thomas-22/blob-indexer-api/issues/309)) ([b288d3a](https://github.com/a-thomas-22/blob-indexer-api/commit/b288d3a27a7480c33471d1908113acfcabdd5508))

## [0.14.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.13.0...blob-indexer-api-v0.14.0) (2026-08-02)


### Features

* **api:** expose beacon slot on blob responses ([#311](https://github.com/a-thomas-22/blob-indexer-api/issues/311)) ([63df591](https://github.com/a-thomas-22/blob-indexer-api/commit/63df59158f529b743e2b28e3c05d9ad1e8ab2144))


### Bug Fixes

* **api:** price cost-comparison calldata equivalent with execution base fee ([#313](https://github.com/a-thomas-22/blob-indexer-api/issues/313)) ([d75bc93](https://github.com/a-thomas-22/blob-indexer-api/commit/d75bc93b3b2aa0e3684997fb91d16c258e38b915))
* pin remaining DB timestamp writes to UTC ([#312](https://github.com/a-thomas-22/blob-indexer-api/issues/312)) ([3627f2e](https://github.com/a-thomas-22/blob-indexer-api/commit/3627f2e926101d1fcf3c139a67407073046a39f7))


### Dependencies

* bump actions/setup-go from 6 to 7 ([#307](https://github.com/a-thomas-22/blob-indexer-api/issues/307)) ([c480ff6](https://github.com/a-thomas-22/blob-indexer-api/commit/c480ff662039975ea58fb7df0500a678f5d7ad25))
* bump actions/setup-python from 6 to 7 ([#308](https://github.com/a-thomas-22/blob-indexer-api/issues/308)) ([bc1212b](https://github.com/a-thomas-22/blob-indexer-api/commit/bc1212b0d2ce6e379ea6daa7d388dbaa252659f0))
* bump github.com/prometheus/client_golang from 1.23.2 to 1.24.1 ([#310](https://github.com/a-thomas-22/blob-indexer-api/issues/310)) ([475fc2f](https://github.com/a-thomas-22/blob-indexer-api/commit/475fc2f1147efb756f68321d85db70d6b90d605e))

## [0.13.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.12.1...blob-indexer-api-v0.13.0) (2026-07-14)


### Features

* learn blob schedule from node (eth_config) to fix Hoodi BPOs ([#303](https://github.com/a-thomas-22/blob-indexer-api/issues/303)) ([5fea2e0](https://github.com/a-thomas-22/blob-indexer-api/commit/5fea2e01c6587e89acc328ea96fd593316f0f909))


### Bug Fixes

* **api:** apply EIP-7918 reserve-price branch in blob fee prediction ([#305](https://github.com/a-thomas-22/blob-indexer-api/issues/305)) ([6f808a9](https://github.com/a-thomas-22/blob-indexer-api/commit/6f808a97042a3a03c730f21b137a5226cea62e5c))


### Dependencies

* bump github.com/go-chi/chi/v5 from 5.3.0 to 5.3.1 ([#301](https://github.com/a-thomas-22/blob-indexer-api/issues/301)) ([fa995e7](https://github.com/a-thomas-22/blob-indexer-api/commit/fa995e7818a19cb27c4848ee47b62755ed1272a5))
* bump golang.org/x/sync from 0.21.0 to 0.22.0 ([#302](https://github.com/a-thomas-22/blob-indexer-api/issues/302)) ([ed73eb4](https://github.com/a-thomas-22/blob-indexer-api/commit/ed73eb4bcaa4014850e63586d68899c83a6caecd))

## [0.12.1](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.12.0...blob-indexer-api-v0.12.1) (2026-07-13)


### Bug Fixes

* **api:** add Swagger annotations to networks endpoints ([#300](https://github.com/a-thomas-22/blob-indexer-api/issues/300)) ([a9eac8f](https://github.com/a-thomas-22/blob-indexer-api/commit/a9eac8f80c4e54e8ccd0d5ad2ad7b7b557b20534))
* **attribution:** update blob-list source URL and treat 404 as no-op ([#297](https://github.com/a-thomas-22/blob-indexer-api/issues/297)) ([c10618a](https://github.com/a-thomas-22/blob-indexer-api/commit/c10618a2ce71f8bdae89237eaad21ec36ba1b1c7))

## [0.12.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.11.0...blob-indexer-api-v0.12.0) (2026-07-13)


### Features

* **indexer:** evict replaced blob transactions and record them in a queryable event log ([#294](https://github.com/a-thomas-22/blob-indexer-api/issues/294)) ([7b6eee3](https://github.com/a-thomas-22/blob-indexer-api/commit/7b6eee33fadfeb94cf88fec889e65b2b1769a0df))

## [0.11.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.10.0...blob-indexer-api-v0.11.0) (2026-07-06)


### Features

* **api:** add /search endpoint resolving typed matches for the search modal ([#288](https://github.com/a-thomas-22/blob-indexer-api/issues/288)) ([015b080](https://github.com/a-thomas-22/blob-indexer-api/commit/015b080cd81b3b6c5118cc9da867a07d20983eb2))
* **api:** add GET /block/{number} for single indexed block lookup ([#286](https://github.com/a-thomas-22/blob-indexer-api/issues/286)) ([e7d3bba](https://github.com/a-thomas-22/blob-indexer-api/commit/e7d3bba2ea5003cb8ecbafc6a401c2712669997b))
* **api:** add indexed block coverage bounds to /status ([#285](https://github.com/a-thomas-22/blob-indexer-api/issues/285)) ([07b3e55](https://github.com/a-thomas-22/blob-indexer-api/commit/07b3e55de5e9f5b189865b590166d9972b87b769))
* **api:** blob lookup by EIP-4844 versioned hash ([#289](https://github.com/a-thomas-22/blob-indexer-api/issues/289)) ([6f52fc3](https://github.com/a-thomas-22/blob-indexer-api/commit/6f52fc3ddb2bddc23f862649e8914b45e0d2f469))
* **api:** raise /blob/pricing blocks cap to 512 for a true 1h window ([#282](https://github.com/a-thomas-22/blob-indexer-api/issues/282)) ([11ec0a8](https://github.com/a-thomas-22/blob-indexer-api/commit/11ec0a89222413a5bf01ac2eb0bf676184c00c4b))
* **api:** time-range filtering for /users via range param ([#283](https://github.com/a-thomas-22/blob-indexer-api/issues/283)) ([ca5d4ec](https://github.com/a-thomas-22/blob-indexer-api/commit/ca5d4ec84ab1155ed70875b7e5da6dbd0b604393))


### Bug Fixes

* **helm:** render all indexer config keys in the ConfigMap ([#291](https://github.com/a-thomas-22/blob-indexer-api/issues/291)) ([888499a](https://github.com/a-thomas-22/blob-indexer-api/commit/888499a345dd23f87526c0a3f17ab4acfb7cc39c))
* **indexer:** fence stale-fork inserts against reorg cleanup and trim surplus blob rows ([#287](https://github.com/a-thomas-22/blob-indexer-api/issues/287)) ([8f44e7f](https://github.com/a-thomas-22/blob-indexer-api/commit/8f44e7f812c5b15af48502daeaeb3d525658454b))
* **indexer:** persist reorg-invalidated range so a crash cannot orphan it ([#292](https://github.com/a-thomas-22/blob-indexer-api/issues/292)) ([da1e448](https://github.com/a-thomas-22/blob-indexer-api/commit/da1e4480c8790ef64fddd156066913c5c82f8cf5))
* **indexer:** recover blocks orphaned below the watermark after a crash ([#290](https://github.com/a-thomas-22/blob-indexer-api/issues/290)) ([4e16252](https://github.com/a-thomas-22/blob-indexer-api/commit/4e162522dfff543090e465a2c03c62045e2d460f))
* **indexer:** stop tip-gap catch-up from orphaning the historical backfill ([#281](https://github.com/a-thomas-22/blob-indexer-api/issues/281)) ([5bb2a0f](https://github.com/a-thomas-22/blob-indexer-api/commit/5bb2a0fc9cc33a8dc031f7b8a0ea7851b0926ac1))

## [0.10.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.9.0...blob-indexer-api-v0.10.0) (2026-07-05)


### Features

* **api:** gap-free WebSocket block updates via LISTEN/NOTIFY, snapshot on connect ([#278](https://github.com/a-thomas-22/blob-indexer-api/issues/278)) ([5858574](https://github.com/a-thomas-22/blob-indexer-api/commit/5858574461185b10462b222d6cd604cf70c588e2))

## [0.9.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.8.1...blob-indexer-api-v0.9.0) (2026-07-05)


### Features

* add machine-readable error_code to API error responses ([#260](https://github.com/a-thomas-22/blob-indexer-api/issues/260)) ([ddf32a7](https://github.com/a-thomas-22/blob-indexer-api/commit/ddf32a77c248f112e2c84fed421d0c6c09b035ca))
* add manual block reindex requests ([#235](https://github.com/a-thomas-22/blob-indexer-api/issues/235)) ([509b02b](https://github.com/a-thomas-22/blob-indexer-api/commit/509b02be13a56b2e8c3edf8f94ba2234e079e2ae))
* **api:** /metrics endpoint + bounded rate-limiter visitor map ([#267](https://github.com/a-thomas-22/blob-indexer-api/issues/267)) ([1ece304](https://github.com/a-thomas-22/blob-indexer-api/commit/1ece304bf270445c03f6d59133bf67aaf5fe8023))
* **api:** add /healthz and /readyz probe endpoints ([#250](https://github.com/a-thomas-22/blob-indexer-api/issues/250)) ([b7a8201](https://github.com/a-thomas-22/blob-indexer-api/commit/b7a8201b8e4e6e6467a26b866fca28af170caf1b))
* **api:** cache /blob/latest and confirmed /blob/{txHash} ([#264](https://github.com/a-thomas-22/blob-indexer-api/issues/264)) ([522c7bf](https://github.com/a-thomas-22/blob-indexer-api/commit/522c7bfdbddf477df4cf18be88115ac35612f100))
* **api:** error_code in rate-limit and middleware error responses ([#268](https://github.com/a-thomas-22/blob-indexer-api/issues/268)) ([b1aa498](https://github.com/a-thomas-22/blob-indexer-api/commit/b1aa498f4a580f32490fff1f3b4810eda4cf4f94))
* serialize pending blob block_number as null on the wire ([#261](https://github.com/a-thomas-22/blob-indexer-api/issues/261)) ([96b1000](https://github.com/a-thomas-22/blob-indexer-api/commit/96b1000bdc85007c6e206277497a2c3dd3408523))


### Bug Fixes

* **api:** address [#239](https://github.com/a-thomas-22/blob-indexer-api/issues/239)/[#250](https://github.com/a-thomas-22/blob-indexer-api/issues/250) review comments + Cloudflare-aware WS client IP ([#251](https://github.com/a-thomas-22/blob-indexer-api/issues/251)) ([fc67285](https://github.com/a-thomas-22/blob-indexer-api/commit/fc67285ca839f8767de6ebe2cbd0c6dbdeaf6706))
* **api:** harden config validation + deterministic default network ([#266](https://github.com/a-thomas-22/blob-indexer-api/issues/266)) ([5d92d24](https://github.com/a-thomas-22/blob-indexer-api/commit/5d92d2459983f617d4dafb6f5eb9b57239b3b46d))
* harden mempool websocket subscriptions ([#237](https://github.com/a-thomas-22/blob-indexer-api/issues/237)) ([8794dcd](https://github.com/a-thomas-22/blob-indexer-api/commit/8794dcd4de9969f181517b3ba2a1bb10b2721b66))
* **helm:** source RPC URLs from a Secret and add liveness probes ([#240](https://github.com/a-thomas-22/blob-indexer-api/issues/240)) ([a484db1](https://github.com/a-thomas-22/blob-indexer-api/commit/a484db1b575b65dce4a45eb3bf217efd1deaa7da))
* **indexer:** reorg depth-cap metric + bounded pending-tx resubscribe backoff ([#265](https://github.com/a-thomas-22/blob-indexer-api/issues/265)) ([f3b3acc](https://github.com/a-thomas-22/blob-indexer-api/commit/f3b3acc313339a906d545f2236c8c65173d02b49))
* speed up short-range chart endpoints ([2e201e2](https://github.com/a-thomas-22/blob-indexer-api/commit/2e201e207d1380c7c798fe1a595c3841f24b99c8))
* **ws:** enforce origin policy and connection caps on WebSocket upgrades ([#239](https://github.com/a-thomas-22/blob-indexer-api/issues/239)) ([a9e90d1](https://github.com/a-thomas-22/blob-indexer-api/commit/a9e90d1a64eaf4ebb8e0bb953540b3cf354dab0a))


### Performance Improvements

* **api:** serve short rolling windows and sub-hour charts from 60s rollups ([#275](https://github.com/a-thomas-22/blob-indexer-api/issues/275)) ([4a7e67d](https://github.com/a-thomas-22/blob-indexer-api/commit/4a7e67ddb502c5b176f78b5ff9c4ec15abe82022))
* **db:** drop the vestigial blobs.confirmed column and its indexes ([#274](https://github.com/a-thomas-22/blob-indexer-api/issues/274)) ([d827d13](https://github.com/a-thomas-22/blob-indexer-api/commit/d827d1361bb6e75298f2fb797cf88f7a379e9ec3))
* **db:** move pending blobs to a dedicated UNLOGGED mempool_blobs table ([#273](https://github.com/a-thomas-22/blob-indexer-api/issues/273)) ([2aea8f7](https://github.com/a-thomas-22/blob-indexer-api/commit/2aea8f7d8963a5548b8be7e36fd7691c92b3cfdf))
* heavy caching for blob-flow views + delta-based write-path triggers ([#272](https://github.com/a-thomas-22/blob-indexer-api/issues/272)) ([5edd091](https://github.com/a-thomas-22/blob-indexer-api/commit/5edd091675409e5f5153bfd09b207b179acd3bf1))
* **indexer:** batch blob writes and metadata upserts into multi-row statements ([#271](https://github.com/a-thomas-22/blob-indexer-api/issues/271)) ([a906429](https://github.com/a-thomas-22/blob-indexer-api/commit/a906429f62737977bb337777e0325dfe8d508a03))


### Dependencies

* bump actions/checkout from 6 to 7 ([#270](https://github.com/a-thomas-22/blob-indexer-api/issues/270)) ([1fcd363](https://github.com/a-thomas-22/blob-indexer-api/commit/1fcd3631f0b133ed42569d15342c36f12e825aaf))
* bump alpine from 3.23 to 3.24 ([#253](https://github.com/a-thomas-22/blob-indexer-api/issues/253)) ([6b329f1](https://github.com/a-thomas-22/blob-indexer-api/commit/6b329f12bdf31a671d0d5781053b37e4317459b2))
* bump github.com/ethereum/go-ethereum from 1.17.3 to 1.17.4 ([#269](https://github.com/a-thomas-22/blob-indexer-api/issues/269)) ([5cec9ee](https://github.com/a-thomas-22/blob-indexer-api/commit/5cec9ee52803cd1b770f48706a8f3470bd452a0f))
* bump golang.org/x/net to v0.55.0 for CVE fixes ([#276](https://github.com/a-thomas-22/blob-indexer-api/issues/276)) ([61b0693](https://github.com/a-thomas-22/blob-indexer-api/commit/61b06935f18d8169f697e7eed0cb9b26147af23d))
* bump golang.org/x/sync from 0.20.0 to 0.21.0 ([#252](https://github.com/a-thomas-22/blob-indexer-api/issues/252)) ([d80f9c4](https://github.com/a-thomas-22/blob-indexer-api/commit/d80f9c4e19ea505b8759c0d313d53b9b30a28748))

## [0.8.1](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.8.0...blob-indexer-api-v0.8.1) (2026-06-14)


### Bug Fixes

* serialize indexer database writes ([#232](https://github.com/a-thomas-22/blob-indexer-api/issues/232)) ([31cd563](https://github.com/a-thomas-22/blob-indexer-api/commit/31cd56362249b7d65d09888e7c376bafc52e4194))

## [0.8.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.7.2...blob-indexer-api-v0.8.0) (2026-06-11)


### Features

* add per-window block counts to /stats/windows ([#222](https://github.com/a-thomas-22/blob-indexer-api/issues/222)) ([a406530](https://github.com/a-thomas-22/blob-indexer-api/commit/a406530b3d809f9cb7182a9d670e199bd83c3ef2))


### Bug Fixes

* auto-recover dirty schema and stop Argo CD killing running migrations ([#225](https://github.com/a-thomas-22/blob-indexer-api/issues/225)) ([5053b81](https://github.com/a-thomas-22/blob-indexer-api/commit/5053b8141cc947d29186702224079652a8b65455))
* report real block threshold counts for rollup-served rolling windows ([#228](https://github.com/a-thomas-22/blob-indexer-api/issues/228)) ([3504cdc](https://github.com/a-thomas-22/blob-indexer-api/commit/3504cdc791def8664d28dc7f14e02a629e9d0204))
* serve wide rolling windows and windowed user stats from chart rollups ([#224](https://github.com/a-thomas-22/blob-indexer-api/issues/224)) ([8890434](https://github.com/a-thomas-22/blob-indexer-api/commit/88904340998012850afe0259f287c864b0209abd))
* unblock app release CI ([#227](https://github.com/a-thomas-22/blob-indexer-api/issues/227)) ([0d4ebb2](https://github.com/a-thomas-22/blob-indexer-api/commit/0d4ebb2c22527e3bb1e480265104b736aed66eb3))

## [0.7.2](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.7.1...blob-indexer-api-v0.7.2) (2026-06-11)


### Performance Improvements

* serve charts from pre-aggregated rollups and cache chart responses ([#216](https://github.com/a-thomas-22/blob-indexer-api/issues/216)) ([13a7271](https://github.com/a-thomas-22/blob-indexer-api/commit/13a7271bfcb0d7f7364e1f24b4e00bc5110732c1))


### Dependencies

* bump gitleaks/gitleaks-action from 2 to 3 ([#215](https://github.com/a-thomas-22/blob-indexer-api/issues/215)) ([ca30537](https://github.com/a-thomas-22/blob-indexer-api/commit/ca30537318f140b52384e6d42698bf86d6a2852f))
* bump golang.org/x/sync from 0.19.0 to 0.20.0 ([#214](https://github.com/a-thomas-22/blob-indexer-api/issues/214)) ([d32729a](https://github.com/a-thomas-22/blob-indexer-api/commit/d32729a7517d99d0f405ea59c7a6ece71d7aa1dc))

## [0.7.1](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.7.0...blob-indexer-api-v0.7.1) (2026-05-26)


### Bug Fixes

* **stats:** remove full-history blob aggregate ([#209](https://github.com/a-thomas-22/blob-indexer-api/issues/209)) ([983a8a0](https://github.com/a-thomas-22/blob-indexer-api/commit/983a8a0b29776d7d8e61e400dc9b4ae28e0efb45))


### Performance Improvements

* add public API rollups ([#211](https://github.com/a-thomas-22/blob-indexer-api/issues/211)) ([4dfab44](https://github.com/a-thomas-22/blob-indexer-api/commit/4dfab446400e4f406e421e364b16b49922e31480))

## [0.7.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.6.0...blob-indexer-api-v0.7.0) (2026-05-26)


### Features

* add chart API endpoints ([#207](https://github.com/a-thomas-22/blob-indexer-api/issues/207)) ([46a60c6](https://github.com/a-thomas-22/blob-indexer-api/commit/46a60c63ca951ea8ef69f127dc9ec2d33a9875ac))


### Bug Fixes

* clarify API cost units ([#201](https://github.com/a-thomas-22/blob-indexer-api/issues/201)) ([37f23f4](https://github.com/a-thomas-22/blob-indexer-api/commit/37f23f4788d174ba7b5d1085f664a522d69d78c3))
* include pricing in websocket new block events ([#206](https://github.com/a-thomas-22/blob-indexer-api/issues/206)) ([7459b9a](https://github.com/a-thomas-22/blob-indexer-api/commit/7459b9a6fa73739688a7753a3a5f69317904799e))
* **indexer:** store one row per blob instead of one row per blob tx ([#203](https://github.com/a-thomas-22/blob-indexer-api/issues/203)) ([2123d22](https://github.com/a-thomas-22/blob-indexer-api/commit/2123d22651214b685373b7c8be9d1ece5cb68a94))
* reduce dashboard database load ([#202](https://github.com/a-thomas-22/blob-indexer-api/issues/202)) ([93ddc67](https://github.com/a-thomas-22/blob-indexer-api/commit/93ddc67e207c520270db4854cf3cc0c06399d197))

## [0.6.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.5.1...blob-indexer-api-v0.6.0) (2026-05-25)


### Features

* add configurable API CORS ([#196](https://github.com/a-thomas-22/blob-indexer-api/issues/196)) ([570d5c6](https://github.com/a-thomas-22/blob-indexer-api/commit/570d5c660ac80a6e0d0401c79a8e9606a275c73d))

## [0.5.1](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.5.0...blob-indexer-api-v0.5.1) (2026-05-25)


### Bug Fixes

* **deps:** bump otel to v1.41.0 (CVE-2026-29181) ([#189](https://github.com/a-thomas-22/blob-indexer-api/issues/189)) ([86300c8](https://github.com/a-thomas-22/blob-indexer-api/commit/86300c80285f0adfb50cd1c6f21aae4a28389b63))
* resume indexer backfill from persisted cursor ([#191](https://github.com/a-thomas-22/blob-indexer-api/issues/191)) ([79a91a2](https://github.com/a-thomas-22/blob-indexer-api/commit/79a91a2e87fc306c3568e8fbfe16c30272501fb1))

## [0.5.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.4.0...blob-indexer-api-v0.5.0) (2026-05-25)


### Features

* expose backfill activity in status ([#182](https://github.com/a-thomas-22/blob-indexer-api/issues/182)) ([c6fc2f8](https://github.com/a-thomas-22/blob-indexer-api/commit/c6fc2f8c902499d06acbbc9409bcf61549aa9b80))
* serve dev API on separate port ([#183](https://github.com/a-thomas-22/blob-indexer-api/issues/183)) ([2b0079d](https://github.com/a-thomas-22/blob-indexer-api/commit/2b0079d1d0f430a1fa669c61d1476ceb26fccff9))


### Bug Fixes

* quiet stale pending transaction lookups ([#184](https://github.com/a-thomas-22/blob-indexer-api/issues/184)) ([ec531b6](https://github.com/a-thomas-22/blob-indexer-api/commit/ec531b61c729ce2f8d072fbcb9f084f5e598a82d))

## [0.4.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.3.0...blob-indexer-api-v0.4.0) (2026-05-25)


### Features

* add blob display helpers ([#177](https://github.com/a-thomas-22/blob-indexer-api/issues/177)) ([f54d701](https://github.com/a-thomas-22/blob-indexer-api/commit/f54d7011c28378ca191567c4711c020a32f0a22c))
* add blob market pressure indicators ([#171](https://github.com/a-thomas-22/blob-indexer-api/issues/171)) ([1542aaa](https://github.com/a-thomas-22/blob-indexer-api/commit/1542aaa213e17257ebdc196cc59a6a7f8b022453))
* add blob mempool pressure endpoint ([#172](https://github.com/a-thomas-22/blob-indexer-api/issues/172)) ([f6c9d12](https://github.com/a-thomas-22/blob-indexer-api/commit/f6c9d125880f2190cd070e9420f56108933b8904))
* add blob user breakdowns ([#175](https://github.com/a-thomas-22/blob-indexer-api/issues/175)) ([fcfab6a](https://github.com/a-thomas-22/blob-indexer-api/commit/fcfab6af87939841725ab2261f1ac9f6001b907d))
* add rolling blob market stats ([#173](https://github.com/a-thomas-22/blob-indexer-api/issues/173)) ([ed4246c](https://github.com/a-thomas-22/blob-indexer-api/commit/ed4246c69d0abbb3901154075590803b6f6e38cb))
* add top unattributed blob users endpoint ([#178](https://github.com/a-thomas-22/blob-indexer-api/issues/178)) ([35f7352](https://github.com/a-thomas-22/blob-indexer-api/commit/35f73528c9d216c514c42dccb7af44fa2f37f491))
* expose blob space occupancy ([#170](https://github.com/a-thomas-22/blob-indexer-api/issues/170)) ([17cebbd](https://github.com/a-thomas-22/blob-indexer-api/commit/17cebbd089192b9905e83df2085e1681c3ccc1ab))
* expose indexer freshness ([#176](https://github.com/a-thomas-22/blob-indexer-api/issues/176)) ([5855971](https://github.com/a-thomas-22/blob-indexer-api/commit/585597186269c0fcdf20469966796874155fb6b9))
* expose realized blob costs ([#169](https://github.com/a-thomas-22/blob-indexer-api/issues/169)) ([f30802a](https://github.com/a-thomas-22/blob-indexer-api/commit/f30802aac96d1df23a6fa0dcda323b191b25392f))
* load blob-list attributions dynamically ([#180](https://github.com/a-thomas-22/blob-indexer-api/issues/180)) ([1fb881a](https://github.com/a-thomas-22/blob-indexer-api/commit/1fb881ac66a5c0b4ee49889a45bea0786ffe42a4))


### Bug Fixes

* gate startup on database schema readiness ([#168](https://github.com/a-thomas-22/blob-indexer-api/issues/168)) ([787b17e](https://github.com/a-thomas-22/blob-indexer-api/commit/787b17e509a3c5dc1147b16fe7bfefa6e4556adc))
* **helm:** use existing DB secret for migrations ([#165](https://github.com/a-thomas-22/blob-indexer-api/issues/165)) ([41905d3](https://github.com/a-thomas-22/blob-indexer-api/commit/41905d3234214b955c50666a8ee98de0661547d1))
* keep failed block retries recoverable ([#166](https://github.com/a-thomas-22/blob-indexer-api/issues/166)) ([8656ac3](https://github.com/a-thomas-22/blob-indexer-api/commit/8656ac33abd04c35110cddf8b0fe4445841dab09))

## [0.3.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.2.0...blob-indexer-api-v0.3.0) (2026-05-24)


### Features

* add blob-flow frontend to Tilt dev setup ([a63f80a](https://github.com/a-thomas-22/blob-indexer-api/commit/a63f80a066d74aeceabbd4d8614f5424a1ed6a2e))
* add blob-flow frontend to Tilt dev setup ([be736db](https://github.com/a-thomas-22/blob-indexer-api/commit/be736dbe9f3d42c0e7a659bc2db0c6c4e3dfeff6))
* add comprehensive blob pricing data and BPO fork support ([54c752f](https://github.com/a-thomas-22/blob-indexer-api/commit/54c752f726e8b96eb91a84d2d57f1b2045587d42))
* add comprehensive blob pricing data and BPO fork support ([2dea5ee](https://github.com/a-thomas-22/blob-indexer-api/commit/2dea5eecf057c2c7dec7721e5b792739d6ff0e0d))
* add Helm chart integration tests with ct and kind ([#60](https://github.com/a-thomas-22/blob-indexer-api/issues/60)) ([d44e474](https://github.com/a-thomas-22/blob-indexer-api/commit/d44e4747af08a43d7cf444602465cc19f37832ae))
* add HTTP 429 rate limit handling for RPC calls ([b815303](https://github.com/a-thomas-22/blob-indexer-api/commit/b815303027e4fa2876219649650d22470138814c))
* add HTTP 429 rate limit handling for RPC calls ([5a94c9b](https://github.com/a-thomas-22/blob-indexer-api/commit/5a94c9b87b3f065ba8869f04d5fab65fb8db8c89))
* add routes ([#128](https://github.com/a-thomas-22/blob-indexer-api/issues/128)) ([83a6770](https://github.com/a-thomas-22/blob-indexer-api/commit/83a677044e3ffe645647aa2ab2c4bf6b12d73c15))
* **api:** add WebSocket real-time blob feed ([#126](https://github.com/a-thomas-22/blob-indexer-api/issues/126)) ([758020d](https://github.com/a-thomas-22/blob-indexer-api/commit/758020de9b019734775203adcca2a260efd6f594))
* **api:** remove hardcoded mock payloads from dev endpoints ([#114](https://github.com/a-thomas-22/blob-indexer-api/issues/114)) ([22b2c14](https://github.com/a-thomas-22/blob-indexer-api/commit/22b2c14825bc646ec4c1098bbdb075749eceb3b6))
* make DB pool sizes and indexer constants configurable ([50303fb](https://github.com/a-thomas-22/blob-indexer-api/commit/50303fb96fc3d5a972bc602db7ef0fec25487442))
* split indexer and API into separate applications ([e0651e2](https://github.com/a-thomas-22/blob-indexer-api/commit/e0651e234f884369bb6cde3e63b5579c48911320))
* split indexer and API into separate applications ([7266f5c](https://github.com/a-thomas-22/blob-indexer-api/commit/7266f5c6eece2ffbac9e7677f5544535091fb408))
* upgrade to Go 1.26 and make govulncheck strict ([518651f](https://github.com/a-thomas-22/blob-indexer-api/commit/518651f9e28dcc9002dbde681c3b26f7b6dd4c01))


### Bug Fixes

* add request body size limit to prevent DoS ([8ca1098](https://github.com/a-thomas-22/blob-indexer-api/commit/8ca10985fc3d4a05f4416d02578162f4f8fd9f90))
* address lint issues and improve test coverage ([954212a](https://github.com/a-thomas-22/blob-indexer-api/commit/954212a5e27932167158dce5f477ebb8803a521f))
* **api:** add baseline security response headers ([#81](https://github.com/a-thomas-22/blob-indexer-api/issues/81)) ([71c01c2](https://github.com/a-thomas-22/blob-indexer-api/commit/71c01c28df78448f4ca957af0f32f4bab4d501b9))
* **api:** cache and bound expensive aggregation queries ([#79](https://github.com/a-thomas-22/blob-indexer-api/issues/79)) ([a80bd53](https://github.com/a-thomas-22/blob-indexer-api/commit/a80bd533b357cd43a073b3f7c5f6deab7910e22d))
* **api:** configure read, write, and idle server timeouts ([#89](https://github.com/a-thomas-22/blob-indexer-api/issues/89)) ([79cf0ce](https://github.com/a-thomas-22/blob-indexer-api/commit/79cf0ceb0a361d5ac83005e12a09e181acd596d0))
* **api:** stop leaking JSON encoder errors to clients ([#78](https://github.com/a-thomas-22/blob-indexer-api/issues/78)) ([08cb88a](https://github.com/a-thomas-22/blob-indexer-api/commit/08cb88a10f2f1aefc54c592c60b5650ac2399e28))
* **api:** validate txHash format before DB lookup ([#85](https://github.com/a-thomas-22/blob-indexer-api/issues/85)) ([8c3d533](https://github.com/a-thomas-22/blob-indexer-api/commit/8c3d53381c487aa64cdffb9852ac3d9a5912cf1b))
* **attribution:** synchronize knownUsers map access ([#83](https://github.com/a-thomas-22/blob-indexer-api/issues/83)) ([7c00bd8](https://github.com/a-thomas-22/blob-indexer-api/commit/7c00bd8e3b78d8ffbc60ed10983de17d1d016090))
* batch UpdateUserLastSeen into a single query to fix N+1 problem ([d128713](https://github.com/a-thomas-22/blob-indexer-api/commit/d128713c49670869c758c8b75e6d02d78c718905))
* **ci:** pin trivy action to a fixed version ([#82](https://github.com/a-thomas-22/blob-indexer-api/issues/82)) ([51989a1](https://github.com/a-thomas-22/blob-indexer-api/commit/51989a1d9aa8715492398800b51bcee1ad06e67b))
* **db:** wrap GetIndexedBlockHash errors with context ([#107](https://github.com/a-thomas-22/blob-indexer-api/issues/107)) ([d7951bb](https://github.com/a-thomas-22/blob-indexer-api/commit/d7951bb8b38a2e4657ace13212df85271b5f6b99))
* **docker:** remove bundled config.yaml from runtime image ([#80](https://github.com/a-thomas-22/blob-indexer-api/issues/80)) ([35cf866](https://github.com/a-thomas-22/blob-indexer-api/commit/35cf866e9603f11c357c8afa4f0ae94f60da05e0))
* **ethereum:** guard against missing latest header number ([#76](https://github.com/a-thomas-22/blob-indexer-api/issues/76)) ([77b673e](https://github.com/a-thomas-22/blob-indexer-api/commit/77b673e6146d9bbfcb6cade742e1ef7abc0d8fc4))
* **ethereum:** harden eth_blobBaseFee parsing ([#77](https://github.com/a-thomas-22/blob-indexer-api/issues/77)) ([e779397](https://github.com/a-thomas-22/blob-indexer-api/commit/e779397000673d3f057d0000f67c5572c384e424))
* gate all /dev/* endpoints behind dev mode middleware ([07c831e](https://github.com/a-thomas-22/blob-indexer-api/commit/07c831ea03d93107d8791867b27a7a2a9c785878))
* harden production readiness ([#154](https://github.com/a-thomas-22/blob-indexer-api/issues/154)) ([0e1b85a](https://github.com/a-thomas-22/blob-indexer-api/commit/0e1b85aaa48f76abbae0303bb17df7a2ffc24de0))
* **helm:** add restrictive pod and container security contexts ([#72](https://github.com/a-thomas-22/blob-indexer-api/issues/72)) ([c521b46](https://github.com/a-thomas-22/blob-indexer-api/commit/c521b466e666a3bbbf982e1f637e8140b6b51ee0))
* **helm:** add service account and database network policy ([#73](https://github.com/a-thomas-22/blob-indexer-api/issues/73)) ([ef84b18](https://github.com/a-thomas-22/blob-indexer-api/commit/ef84b182288517d472af4b5a931e462ebc4c4590))
* **helm:** stabilize chart CI install ([#157](https://github.com/a-thomas-22/blob-indexer-api/issues/157)) ([fd0bb18](https://github.com/a-thomas-22/blob-indexer-api/commit/fd0bb18afcbf7ea626bb682bf15da862443fc808))
* **indexer:** avoid global cancel on single network failure ([#110](https://github.com/a-thomas-22/blob-indexer-api/issues/110)) ([f29fe20](https://github.com/a-thomas-22/blob-indexer-api/commit/f29fe20d7375b9aad509a79429437bda65920747))
* **indexer:** clean up stale pending blobs and promote on confirmation ([#125](https://github.com/a-thomas-22/blob-indexer-api/issues/125)) ([08ab8d6](https://github.com/a-thomas-22/blob-indexer-api/commit/08ab8d64b6ab50b46941cc6ebc9a2dc1d8521fe7))
* **indexer:** evict permanently failed blocks from retry map ([#90](https://github.com/a-thomas-22/blob-indexer-api/issues/90)) ([bb8e8ed](https://github.com/a-thomas-22/blob-indexer-api/commit/bb8e8edc2eda440a98ff498499ccb26de9da3942))
* **indexer:** recover from panics in block worker loop ([#74](https://github.com/a-thomas-22/blob-indexer-api/issues/74)) ([7475623](https://github.com/a-thomas-22/blob-indexer-api/commit/74756238112f00384091032b1f94fc376b0a5768))
* **indexer:** stop 128x overcount in blob_size_bytes ([#96](https://github.com/a-thomas-22/blob-indexer-api/issues/96)) ([b994122](https://github.com/a-thomas-22/blob-indexer-api/commit/b994122ffc3356624e1694476959cb3bbce4cd6d))
* **indexer:** use context-driven worker shutdown without channel close ([#84](https://github.com/a-thomas-22/blob-indexer-api/issues/84)) ([1762a44](https://github.com/a-thomas-22/blob-indexer-api/commit/1762a44cfe66431cf135bbab24e1a9bac4da68e1))
* **indexer:** wrap reorg and reindex deletes in transactions ([#75](https://github.com/a-thomas-22/blob-indexer-api/issues/75)) ([d66dc0c](https://github.com/a-thomas-22/blob-indexer-api/commit/d66dc0c8a1b3ee404750bea6aaf66ad606757294))
* **logger:** honor configured log format in initialization ([#105](https://github.com/a-thomas-22/blob-indexer-api/issues/105)) ([81612df](https://github.com/a-thomas-22/blob-indexer-api/commit/81612dfad329b843b548aa4f0e41fcfce1a0e225))
* prevent in-flight query failures by correcting shutdown ordering ([fb2f36b](https://github.com/a-thomas-22/blob-indexer-api/commit/fb2f36b62c60b8059b4620bf4d0e134801ed3df7))
* publish helm chart without bundled postgres ([#159](https://github.com/a-thomas-22/blob-indexer-api/issues/159)) ([d4b72f1](https://github.com/a-thomas-22/blob-indexer-api/commit/d4b72f1f1d157074549280d7131e267eb1f0cc1c))
* remove Railway config and migrate golangci-lint config ([1c00abf](https://github.com/a-thomas-22/blob-indexer-api/commit/1c00abf9b6def70f3952f6b7046335fecb819d2b))
* rename max to maxBlobs to avoid builtin shadow lint error ([6620632](https://github.com/a-thomas-22/blob-indexer-api/commit/66206324652e80d587e68a43e41fbc52e3ed71c2))
* resolve CI failures in mod-tidy, govulncheck, and dependency-review ([bbfca86](https://github.com/a-thomas-22/blob-indexer-api/commit/bbfca86d7934b1c91e2bb05df70e26704548b86c))
* resolve lint errors and restore test coverage above 50% ([2307a86](https://github.com/a-thomas-22/blob-indexer-api/commit/2307a86d3d0e8e4ddfa23b38adae5220ab2fcaf7))
* restrict Tilt deploys to local kind-dev cluster ([#124](https://github.com/a-thomas-22/blob-indexer-api/issues/124)) ([c390c94](https://github.com/a-thomas-22/blob-indexer-api/commit/c390c94e9f20208f0813fa5103b20e203002c81b))
* **security:** avoid unbounded txpool_content mempool calls ([#71](https://github.com/a-thomas-22/blob-indexer-api/issues/71)) ([21af3fd](https://github.com/a-thomas-22/blob-indexer-api/commit/21af3fdbaa4dbc43c2d65889d133e2d0c934332c))
* **security:** make DB sslmode configurable and enforce in non-dev ([#68](https://github.com/a-thomas-22/blob-indexer-api/issues/68)) ([27ef8aa](https://github.com/a-thomas-22/blob-indexer-api/commit/27ef8aae4fc75a7910aecd40fe483019c5d5f16a))
* **security:** move DB URL from ConfigMap to Secret ([#67](https://github.com/a-thomas-22/blob-indexer-api/issues/67)) ([6b92539](https://github.com/a-thomas-22/blob-indexer-api/commit/6b92539636a3c73630b99eb0928f424921239e95))
* **security:** remove spoofable X-Real-Ip from rate limiter ([#69](https://github.com/a-thomas-22/blob-indexer-api/issues/69)) ([92be2f4](https://github.com/a-thomas-22/blob-indexer-api/commit/92be2f46bdf2dd7234976e9fa14dcc7a776bd0d8))
* **security:** require API key for dev endpoints ([#70](https://github.com/a-thomas-22/blob-indexer-api/issues/70)) ([2603af2](https://github.com/a-thomas-22/blob-indexer-api/commit/2603af2812c6563609aa49aba39c664dbaa77062))
* SQL injection vulnerability in DevDatabase handler ([48cf610](https://github.com/a-thomas-22/blob-indexer-api/commit/48cf6100cc5d849c04f08cc51ea176788a5a2bf4))
* **tilt:** fix broken dev setup and align with production config ([#127](https://github.com/a-thomas-22/blob-indexer-api/issues/127)) ([1b31fd0](https://github.com/a-thomas-22/blob-indexer-api/commit/1b31fd0649e51a04c618b8a39bd2e71dae388e27))
* update coverage tests for new insertBlockData signature and block_metrics ([2787fa0](https://github.com/a-thomas-22/blob-indexer-api/commit/2787fa0cca2d58b620cf6abdbd06953caf94cf2e))


### Dependencies

* bump github.com/go-chi/chi/v5 from 5.2.5 to 5.3.0 ([#155](https://github.com/a-thomas-22/blob-indexer-api/issues/155)) ([ff274a3](https://github.com/a-thomas-22/blob-indexer-api/commit/ff274a3c1aed641788492bb91bdb362ef3c2b591))

## [0.2.0](https://github.com/a-thomas-22/blob-indexer-api/compare/blob-indexer-api-v0.1.0...blob-indexer-api-v0.2.0) (2026-03-09)


### Features

* add pagination offset support to API endpoints ([2b4ef9e](https://github.com/a-thomas-22/blob-indexer-api/commit/2b4ef9ec3db27ab85cd2a4d7f81d2adbfe48042b))
* **api:** add API versioning with /api/v1/ prefix ([f3957b3](https://github.com/a-thomas-22/blob-indexer-api/commit/f3957b3c94e1031ccbb28e4da57e11fa095abbdc))
* **api:** add Content-Type validation for POST/PUT/PATCH endpoints ([80940ad](https://github.com/a-thomas-22/blob-indexer-api/commit/80940addd24239fb0374bd7115da9b3e2b52b22a))


### Bug Fixes

* address remaining lint issues after CI-fix cherry-pick ([ae78a6a](https://github.com/a-thomas-22/blob-indexer-api/commit/ae78a6ad974f662405c01fff7da3fd5721758ab9))
* **api:** handle JSON encode error in content-type middleware ([687ac03](https://github.com/a-thomas-22/blob-indexer-api/commit/687ac031f3be30532a4efc3c301079179bb73271))
* apply goimports grouping in config imports ([9d5cb15](https://github.com/a-thomas-22/blob-indexer-api/commit/9d5cb1569459ce1e4fc9d7725a36d0a99045acd4))
* replace fmt.Printf with structured zap logger in config package ([39542ac](https://github.com/a-thomas-22/blob-indexer-api/commit/39542ac08c9ce1a62fda5d3e6d50ebbf1702a4d2))
