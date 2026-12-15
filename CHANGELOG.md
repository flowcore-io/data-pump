# Changelog

## Unreleased

### Bug Fixes

* Persist the last contiguous completed event instead of the first unfinished event. Resume remains exclusive (`afterEventId`). Existing cursors written by older versions are not automatically reset and cannot recover an event that was already skipped.
* Prevent throwing terminal-failure callbacks from retaining unreachable checkpoint items and permanently stalling fetching.

### Observability

* Report checkpoint-queue depth in pump pulses and `flowcore_data_pump_checkpoint_queue_depth_gauge` so bounded gap backpressure is distinguishable from an idle buffer.

## [0.26.0](https://github.com/flowcore-io/data-pump/compare/v0.25.0...v0.26.0) (2026-12-15)


### Features

* add opt-in read lag for late event visibility ([#111](https://github.com/flowcore-io/data-pump/issues/111)) ([ee13c8a](https://github.com/flowcore-io/data-pump/commit/ee13c8a958a1ac8eb0b1314faa427fbd55ec0b44))

## [0.25.0](https://github.com/flowcore-io/data-pump/compare/v0.24.0...v0.25.0) (2026-11-05)


### Features

* support strict notification authentication ([#108](https://github.com/flowcore-io/data-pump/issues/108)) ([2b1049a](https://github.com/flowcore-io/data-pump/commit/2b1049a137171fd2161ffae85d82063fd9af7005))

## [0.24.0](https://github.com/flowcore-io/data-pump/compare/v0.23.4...v0.24.0) (2026-10-30)


### Features

* configure WebSocket worker delivery timeout ([#106](https://github.com/flowcore-io/data-pump/issues/106)) ([34271ea](https://github.com/flowcore-io/data-pump/commit/34271eafa4746cf124435bd1b962a93f9ca80fef))

## [0.23.4](https://github.com/flowcore-io/data-pump/compare/v0.23.3...v0.23.4) (2026-10-08)


### Bug Fixes

* fence async startup and support exact resume buckets ([ee81730](https://github.com/flowcore-io/data-pump/commit/ee81730ba616a16fb9956bbc949c64e46a33930b))
* fence async startup and support exact resume buckets ([f885e80](https://github.com/flowcore-io/data-pump/commit/f885e801eb2c57281984e213681b5e8d15369101))
* **notifier:** avoid logging websocket error payloads ([43f4a3c](https://github.com/flowcore-io/data-pump/commit/43f4a3cc8b2d5b94fbf8f87f7aa08a4a75b2f2ff))
* **notifier:** avoid logging websocket error payloads ([3ca1af9](https://github.com/flowcore-io/data-pump/commit/3ca1af98e8f44e9cb62544b26330be0ecf516f52))

## [0.23.3](https://github.com/flowcore-io/data-pump/compare/v0.23.2...v0.23.3) (2026-09-23)


### Bug Fixes

* checkpoint only contiguous completed events ([0307aac](https://github.com/flowcore-io/data-pump/commit/0307aaca433a4d6522e7dff21b23110653a61f63))

## [0.23.2](https://github.com/flowcore-io/data-pump/compare/v0.23.1...v0.23.2) (2026-09-23)


### Bug Fixes

* remove legacy SDK dependency ([#99](https://github.com/flowcore-io/data-pump/issues/99)) ([5f93fb2](https://github.com/flowcore-io/data-pump/commit/5f93fb2fef0e6e4d7c08a26f4205740652d12c89))

## [0.23.1](https://github.com/flowcore-io/data-pump/compare/v0.23.0...v0.23.1) (2026-09-15)


### Bug Fixes

* **ci:** allow the npm publish to be dispatched manually ([#96](https://github.com/flowcore-io/data-pump/issues/96)) ([80c804d](https://github.com/flowcore-io/data-pump/commit/80c804d8443730bd06d591764169cc7f466dcf5d))
* **ci:** publish to npm on node 22 ([#94](https://github.com/flowcore-io/data-pump/issues/94)) ([2a88186](https://github.com/flowcore-io/data-pump/commit/2a88186912164f675d6e0b1a86904f66b4c6018c))
* **ci:** publish to npm the way the other Flowcore libraries do ([#97](https://github.com/flowcore-io/data-pump/issues/97)) ([6f6df28](https://github.com/flowcore-io/data-pump/commit/6f6df284025049293b23140f1d31f4c763db6b05))

## [0.23.0](https://github.com/flowcore-io/data-pump/compare/v0.22.3...v0.23.0) (2026-09-15)


### Features

* **pump:** add pause and resume for delivery ([#91](https://github.com/flowcore-io/data-pump/issues/91)) ([e9c6904](https://github.com/flowcore-io/data-pump/commit/e9c69043d6dfb52588b125c53c720ee8033d263c))
* **pump:** allow a pump to be constructed already paused ([#93](https://github.com/flowcore-io/data-pump/issues/93)) ([221925a](https://github.com/flowcore-io/data-pump/commit/221925a1844e1a7f6374797cd3b0a48fb3919d2e))

## [0.22.3](https://github.com/flowcore-io/data-pump/compare/v0.22.2...v0.22.3) (2026-09-01)


### Bug Fixes

* restart resumes the process loop and the pulse emitter ([#90](https://github.com/flowcore-io/data-pump/issues/90)) ([6acec00](https://github.com/flowcore-io/data-pump/commit/6acec00e6e90c382168798af99a059d61432f801))


### Performance Improvements

* optimize replay buffer metrics and bucket traversal ([#88](https://github.com/flowcore-io/data-pump/issues/88)) ([216ab80](https://github.com/flowcore-io/data-pump/commit/216ab80f8fa64a32769e193f590c972f4b96b2d8))

## [0.22.2](https://github.com/flowcore-io/data-pump/compare/v0.22.1...v0.22.2) (2026-07-16)


### Bug Fixes

* prettier-errors ([952d5ea](https://github.com/flowcore-io/data-pump/commit/952d5eaa822328dbcd25c76f05678da00cc4da6e))
* readme file not containing features ([af40911](https://github.com/flowcore-io/data-pump/commit/af40911bbbf8b9845af9844b8efb91faac96bb90))

## [0.22.1](https://github.com/flowcore-io/data-pump/compare/v0.22.0...v0.22.1) (2026-06-12)


### Bug Fixes

* use trusted publishing for npm release ([#83](https://github.com/flowcore-io/data-pump/issues/83)) ([cd517d2](https://github.com/flowcore-io/data-pump/commit/cd517d2923798615d232d5b9262e8a981fa2d5f2))

## [0.22.0](https://github.com/flowcore-io/data-pump/compare/v0.21.4...v0.22.0) (2026-06-12)


### Features

* migrate project to bun ([#80](https://github.com/flowcore-io/data-pump/issues/80)) ([073812d](https://github.com/flowcore-io/data-pump/commit/073812d22b7aa85a28c9a354a9cbccb5117d8684))


### Bug Fixes

* ignore release-please manifest formatting ([#82](https://github.com/flowcore-io/data-pump/issues/82)) ([3e6cfd0](https://github.com/flowcore-io/data-pump/commit/3e6cfd04875522352320c45d4f642db07dba0938))

## [0.21.4](https://github.com/flowcore-io/data-pump/compare/v0.21.3...v0.21.4) (2026-06-09)


### Bug Fixes

* **notifier:** arm timeout/abort before connect() to prevent hung-reconnect wedge ([#78](https://github.com/flowcore-io/data-pump/issues/78)) ([0fe4bbb](https://github.com/flowcore-io/data-pump/commit/0fe4bbbbda38ff58804403765832f41d2950a6df))

## [0.21.3](https://github.com/flowcore-io/data-pump/compare/v0.21.2...v0.21.3) (2026-06-02)


### Bug Fixes

* demote lifecycle logs ([#76](https://github.com/flowcore-io/data-pump/issues/76)) ([8c20a9f](https://github.com/flowcore-io/data-pump/commit/8c20a9fcc1dfc4fa381ae3686db7e87ceeb3bfe4))

## [0.21.2](https://github.com/flowcore-io/data-pump/compare/v0.21.1...v0.21.2) (2026-05-13)


### Bug Fixes

* **data-pump:** self-heal main fetch loop on error and validate restart input ([#74](https://github.com/flowcore-io/data-pump/issues/74)) ([7fbbe1d](https://github.com/flowcore-io/data-pump/commit/7fbbe1d25851eef4003051aa34e48a93d1669172))

## [0.21.1](https://github.com/flowcore-io/data-pump/compare/v0.21.0...v0.21.1) (2026-05-10)


### Bug Fixes

* **notifier:** resolve waitWebSocket promise on WS error to prevent pull-loop wedge ([#72](https://github.com/flowcore-io/data-pump/issues/72)) ([d76ee0f](https://github.com/flowcore-io/data-pump/commit/d76ee0f0b5431f6a250a46948ad0c39693135c9c))

## [0.21.0](https://github.com/flowcore-io/data-pump/compare/v0.20.0...v0.21.0) (2026-04-24)


### Features

* thread sourceId through PulseEmitter ([#70](https://github.com/flowcore-io/data-pump/issues/70)) ([119f364](https://github.com/flowcore-io/data-pump/commit/119f3641fc3c9360b8581e512dcb6ebbb6e4cda1))

## [0.20.0](https://github.com/flowcore-io/data-pump/compare/v0.19.1...v0.20.0) (2026-04-08)


### Features

* configurable log levels for pulse success and failure ([#68](https://github.com/flowcore-io/data-pump/issues/68)) ([71fe82a](https://github.com/flowcore-io/data-pump/commit/71fe82a0a9976b018fd71d5fd54b98cf9b6d5017))

## [0.19.1](https://github.com/flowcore-io/data-pump/compare/v0.19.0...v0.19.1) (2026-03-31)


### Bug Fixes

* restart processLoop and leader pump on error with exponential backoff ([#66](https://github.com/flowcore-io/data-pump/issues/66)) ([980770f](https://github.com/flowcore-io/data-pump/commit/980770fc53dbc416faf3fc2939d146442d756965))

## [0.19.0](https://github.com/flowcore-io/data-pump/compare/v0.18.1...v0.19.0) (2026-03-27)


### Features

* stagger pulse emissions with random initial delay ([ee8e3cf](https://github.com/flowcore-io/data-pump/commit/ee8e3cf988bb9d71451daa46ca43c54b2a44e57e))

## [0.18.1](https://github.com/flowcore-io/data-pump/compare/v0.18.0...v0.18.1) (2026-03-27)


### Bug Fixes

* include error message in pulse emission warning log ([5019c70](https://github.com/flowcore-io/data-pump/commit/5019c70c40dc49320b4075ea7ee53eec853453e4))

## [0.18.0](https://github.com/flowcore-io/data-pump/compare/v0.17.0...v0.18.0) (2026-03-26)


### Features

* add K8s integration test suite for cluster mode ([9ae9869](https://github.com/flowcore-io/data-pump/commit/9ae98690af3fa7ff4de8ad81fa2f40ba4820274d))
* add Kubernetes integration test suite for cluster mode ([2012dff](https://github.com/flowcore-io/data-pump/commit/2012dff0ac8acc1e0966d326673d1eb5f961b416))
* add PulseEmitter for periodic pump status reporting ([3da799b](https://github.com/flowcore-io/data-pump/commit/3da799be0392610768e2b121731d2812efc3c284))
* unified NATS mode for notification and cluster event distribution ([b616c18](https://github.com/flowcore-io/data-pump/commit/b616c18153680fc7ffe20aa616e37ef366a3b023))


### Bug Fixes

* check leader via PG lease table instead of curl ([f2840a0](https://github.com/flowcore-io/data-pump/commit/f2840a021392e2f954533ea56a6188de57b51ef5))
* delay event delivery to allow cluster formation ([b71f1dc](https://github.com/flowcore-io/data-pump/commit/b71f1dc02eec5f235c239195cf0d766cc5948347))
* use latest Deno image to support lockfile v5 ([c730f3e](https://github.com/flowcore-io/data-pump/commit/c730f3e4c82d56b9de77331a1f1ecf3c57440096))

## [0.17.0](https://github.com/flowcore-io/data-pump/compare/v0.16.5...v0.17.0) (2026-03-19)


### Features

* add cluster mode with leader election and WebSocket worker mesh ([34ecce7](https://github.com/flowcore-io/data-pump/commit/34ecce7d80413364e96a21c634f103b1da1576c6))
* cluster mode with leader election & WebSocket worker mesh ([d2e2e47](https://github.com/flowcore-io/data-pump/commit/d2e2e473770f52c59981dcdf4327f1bb96555784))


### Bug Fixes

* correct FlowcoreEvent type in test fixture ([3139702](https://github.com/flowcore-io/data-pump/commit/31397024faa7cd259d9c63334f1258b6eceaac96))
* resolve deno lint issues (require-await, unused imports) ([d5ef0ba](https://github.com/flowcore-io/data-pump/commit/d5ef0bafc6956793579f30e609d09adefb2b6128))

## [0.16.5](https://github.com/flowcore-io/data-pump/compare/v0.16.4...v0.16.5) (2026-03-18)


### Bug Fixes

* **deps:** bump @flowcore/sdk to ^1.70.0 ([455f7cc](https://github.com/flowcore-io/data-pump/commit/455f7ccb46e7832e43008cbacc826a8831141673))

## [0.16.4](https://github.com/flowcore-io/data-pump/compare/v0.16.3...v0.16.4) (2026-03-05)


### Bug Fixes

* **ci:** update npm publish for OIDC trusted publishing ([854a2ea](https://github.com/flowcore-io/data-pump/commit/854a2eaa755d1a67d5cfe66fb156aa43507932eb))

## [0.16.3](https://github.com/flowcore-io/data-pump/compare/v0.16.2...v0.16.3) (2026-03-05)


### Bug Fixes

* **ci:** updated npm publish ([2558a28](https://github.com/flowcore-io/data-pump/commit/2558a287950ff3179f1d52dc87f65b5b4714a02b))

## [0.16.2](https://github.com/flowcore-io/data-pump/compare/v0.16.1...v0.16.2) (2026-03-05)


### Bug Fixes

* regenerate deno.lock with frozen-compatible entries ([474839d](https://github.com/flowcore-io/data-pump/commit/474839d127a3e7be0ad29c9c5137e96a07ec7a5a))
* update @flowcore/sdk to ^1.68.0 for dedicated URL resolution ([5f1974a](https://github.com/flowcore-io/data-pump/commit/5f1974ae1aeeb8bf089e9e337a6e0ab9fa19edf0))
* update SDK to ^1.68.0 for dedicated URL resolution ([0c8dc18](https://github.com/flowcore-io/data-pump/commit/0c8dc18390c9fa1311a4c504e35e7c181209fb73))
* use bare specifiers for test imports to satisfy deno lint ([a8a11a0](https://github.com/flowcore-io/data-pump/commit/a8a11a08afb8d0d5ee0f0c7997511af374c5f453))

## [0.16.1](https://github.com/flowcore-io/data-pump/compare/v0.16.0...v0.16.1) (2025-08-07)


### Bug Fixes

* **cursor:** :sparkles: add memory mesh MCP integration rules ([c3eafda](https://github.com/flowcore-io/data-pump/commit/c3eafda233b9b29b7b1b60cf5d522d34e579d483))

## [0.16.0](https://github.com/flowcore-io/data-pump/compare/v0.15.1...v0.16.0) (2025-07-24)


### Features

* support new api key format ([52017e0](https://github.com/flowcore-io/data-pump/commit/52017e0ed720af9b0aa6765db29ac024dfc56c23))
* support new api key format ([ca9955f](https://github.com/flowcore-io/data-pump/commit/ca9955f17948d10daad29f39980537336fd9c908))


### Bug Fixes

* add comments ([316f7e8](https://github.com/flowcore-io/data-pump/commit/316f7e83e299f39f6069d119db3183eedf5d2f04))
* fix type ([1f98ecf](https://github.com/flowcore-io/data-pump/commit/1f98ecf1bbb82ab32bf151d6a863d8ed3e93c7c8))
* fix type ([1c6242d](https://github.com/flowcore-io/data-pump/commit/1c6242df1730e56a27c2537686684e373e591213))

## [0.15.1](https://github.com/flowcore-io/data-pump/compare/v0.15.0...v0.15.1) (2025-06-27)


### Bug Fixes

* add finally failed handler ([e719e8d](https://github.com/flowcore-io/data-pump/commit/e719e8d29493c56d58aa799f6932d66476c0e2e5))

## [0.15.0](https://github.com/flowcore-io/data-pump/compare/v0.14.0...v0.15.0) (2025-06-03)


### Features

* **data-pump:** :sparkles: add acknowledgment timeout scaling and timeout management ([17ea18d](https://github.com/flowcore-io/data-pump/commit/17ea18d6cef86ad73a77158a1008ce353e3471bb))


### Bug Fixes

* **data-pump:** :art: reverted concurrency changes ([0f0b29c](https://github.com/flowcore-io/data-pump/commit/0f0b29ce5a807cd5bf0e6a44798310ee409adab1))
* **data-pump:** :art: update timeoutId type to use ReturnType of setTimeout ([132aba2](https://github.com/flowcore-io/data-pump/commit/132aba2153e70b8532fab3cfc53816e2d9450c21))
* **deno:** :art: update deno.lock version and format deno.json ([9bf22c7](https://github.com/flowcore-io/data-pump/commit/9bf22c767f3e2c3c413386d38e4f2d60cdd586f8))

## [0.14.0](https://github.com/flowcore-io/data-pump/compare/v0.13.0...v0.14.0) (2025-06-03)


### Features

* **data-pump:** :sparkles: add acknowledgment timeout scaling and timeout management ([64fdc7e](https://github.com/flowcore-io/data-pump/commit/64fdc7e099820922d3ae5f8eee42308d427069dc))


### Bug Fixes

* **data-pump:** :art: update timeoutId type to use ReturnType of setTimeout ([96ce40c](https://github.com/flowcore-io/data-pump/commit/96ce40c0d2ecdf564a5d63b12a6f948b56f4ab41))
* **deno:** :art: update deno.lock version and format deno.json ([80f634e](https://github.com/flowcore-io/data-pump/commit/80f634ef88626ab9476890076e96212611ebb1c0))

## [0.13.0](https://github.com/flowcore-io/data-pump/compare/v0.12.4...v0.13.0) (2025-05-01)


### Features

* **dependencies:** :sparkles: update @flowcore/sdk to version 1.38.0 added include sensitive data functionality ([0bfc953](https://github.com/flowcore-io/data-pump/commit/0bfc953e82ca1e704c4d2d89a5783bebb69cbdbb))

## [0.12.4](https://github.com/flowcore-io/data-pump/compare/v0.12.3...v0.12.4) (2025-05-01)


### Bug Fixes

* update sdk ([339d28d](https://github.com/flowcore-io/data-pump/commit/339d28d5d0700971221c44990e86d51004fd4c7d))

## [0.12.3](https://github.com/flowcore-io/data-pump/compare/v0.12.2...v0.12.3) (2025-05-01)


### Bug Fixes

* fix for fetch events ([b3444db](https://github.com/flowcore-io/data-pump/commit/b3444db7d95bf61114c2c593825322e5e7925b07))

## [0.12.2](https://github.com/flowcore-io/data-pump/compare/v0.12.1...v0.12.2) (2025-04-30)


### Bug Fixes

* **dependencies:** :arrow_up: update @flowcore/sdk to version 1.36.1 ([9386a69](https://github.com/flowcore-io/data-pump/commit/9386a691e2b602fbe9691667b80f6f88f176e2de))
* **dependencies:** :sparkles: add @flowcore/sdk version 1.36.1 to deno.lock ([feb3c86](https://github.com/flowcore-io/data-pump/commit/feb3c86cdf30969a54635ff2914a80f46a45207c))

## [0.12.1](https://github.com/flowcore-io/data-pump/compare/v0.12.0...v0.12.1) (2025-04-16)


### Bug Fixes

* fix pagination of events ([2ef1af8](https://github.com/flowcore-io/data-pump/commit/2ef1af835c1083560fdcb4521153f448ae56eed7))
* fix pagination of events ([d0b3301](https://github.com/flowcore-io/data-pump/commit/d0b3301aef82c2ae7b357d8287fb4ed9cc4e6ef2))

## [0.12.0](https://github.com/flowcore-io/data-pump/compare/v0.11.0...v0.12.0) (2025-04-14)


### Features

* remove old datapump code ([d940e25](https://github.com/flowcore-io/data-pump/commit/d940e25bf9e5c67a6609d33f741c23b3dad3ca23))


### Bug Fixes

* add 1 sec delay when rechecking for events in livemode ([024a9e0](https://github.com/flowcore-io/data-pump/commit/024a9e09dbd9998e36257f29c154d50ed82ff7a4))
* add no op logger ([fd83978](https://github.com/flowcore-io/data-pump/commit/fd83978275b1102b80c853dd53c00764b747a9c7))

## [0.11.0](https://github.com/flowcore-io/data-pump/compare/v0.10.0...v0.11.0) (2025-04-14)


### Features

* **data-pump:** :sparkles: enhance FlowcoreDataSource with detailed JSDoc comments ([1e3308d](https://github.com/flowcore-io/data-pump/commit/1e3308d6c1aca7da47c96650f0b1e9ef9c8b7c8a))

## [0.10.0](https://github.com/flowcore-io/data-pump/compare/v0.9.0...v0.10.0) (2025-04-14)


### Features

* **data-pump:** :sparkles: export data source module ([6208e42](https://github.com/flowcore-io/data-pump/commit/6208e42bbf59e67d70235833a08d6e116b29dc60))

## [0.9.0](https://github.com/flowcore-io/data-pump/compare/v0.8.3...v0.9.0) (2025-04-14)


### Features

* **data-pump:** :sparkles: allow data source override in create method ([4af96f1](https://github.com/flowcore-io/data-pump/commit/4af96f1daa75842abbe9eb9f241b8bc22cc76d53))


### Bug Fixes

* :rotating_light: fixed linting errors ([a0304a3](https://github.com/flowcore-io/data-pump/commit/a0304a3abf0f58cc53ecb584869bb4a94c6b5d66))

## [0.8.3](https://github.com/flowcore-io/data-pump/compare/v0.8.2...v0.8.3) (2025-04-09)


### Bug Fixes

* change runners ([cea7bdf](https://github.com/flowcore-io/data-pump/commit/cea7bdfac67ad5bda9643ad6b369b9a7630de4ae))
* fix for stopat ([985d5fb](https://github.com/flowcore-io/data-pump/commit/985d5fb6f5afed3291216131583db0ac11a4384e))

## [0.8.2](https://github.com/flowcore-io/data-pump/compare/v0.8.1...v0.8.2) (2025-04-02)


### Bug Fixes

* **dependencies:** :arrow_up: update @flowcore/sdk to version 1.24.4 ([986ff61](https://github.com/flowcore-io/data-pump/commit/986ff61f8cb4eb31e198b9873d1f085284562faa))

## [0.8.1](https://github.com/flowcore-io/data-pump/compare/v0.8.0...v0.8.1) (2025-04-02)


### Bug Fixes

* **flowcore-client:** :poop: add directMode parameter to execute method ([0cf88ba](https://github.com/flowcore-io/data-pump/commit/0cf88ba4e82092a992d0b68b4eff5207322961ea))

## [0.8.0](https://github.com/flowcore-io/data-pump/compare/v0.7.2...v0.8.0) (2025-04-02)


### Features

* **data-source:** :poop: add directMode and noTranslation options to FlowcoreNotifier ([fabc73e](https://github.com/flowcore-io/data-pump/commit/fabc73ebeff27a34381504c7f100ecddfaf36a34))

## [0.7.2](https://github.com/flowcore-io/data-pump/compare/v0.7.1...v0.7.2) (2025-04-02)


### Bug Fixes

* **data-source:** :poop: add debug logs for options and translations ([ec93b67](https://github.com/flowcore-io/data-pump/commit/ec93b675eaab743d5dd1aba7842c1aa2fa6e6474))

## [0.7.1](https://github.com/flowcore-io/data-pump/compare/v0.7.0...v0.7.1) (2025-04-02)


### Bug Fixes

* **deno:** :poop: update Flowcore SDK to version 1.24.3 ([b830721](https://github.com/flowcore-io/data-pump/commit/b830721d1b6c61dae7682948073224b854d784f4))

## [0.7.0](https://github.com/flowcore-io/data-pump/compare/v0.6.0...v0.7.0) (2025-04-02)


### Features

* **data-source:** :sparkles: add directMode option to FlowcoreDataPump and FlowcoreDataSource ([4d199f3](https://github.com/flowcore-io/data-pump/commit/4d199f392e4a9e755661b5182982cc62d8c261be))


### Bug Fixes

* **deno.lock:** :sparkles: add rxjs dependency to Flowcore SDK ([9883816](https://github.com/flowcore-io/data-pump/commit/98838161c44b33b276d485a6e3595c70220865d9))

## [0.6.0](https://github.com/flowcore-io/data-pump/compare/v0.5.0...v0.6.0) (2025-04-02)


### Features

* **data-source:** :sparkles: add noTranslation option to FlowcoreDataPump and FlowcoreDataSource ([692b79e](https://github.com/flowcore-io/data-pump/commit/692b79e2f1b07b1300a7ab016ec39efb23dc578b))

## [0.5.0](https://github.com/flowcore-io/data-pump/compare/v0.4.2...v0.5.0) (2025-04-02)


### Features

* **data-pump:** :sparkles: add baseUrlOverride option to FlowcoreDataPump and FlowcoreDataSource ([ab898b4](https://github.com/flowcore-io/data-pump/commit/ab898b4f0550f5e56fe4d2d794c5d70d8673b7cc))
* **data-source:** :sparkles: add urlOverride option to FlowcoreDataSource ([b72f8ad](https://github.com/flowcore-io/data-pump/commit/b72f8ade4c521657aaebe4861a2ff10b16fed7d5))

## [0.4.2](https://github.com/flowcore-io/data-pump/compare/v0.4.1...v0.4.2) (2025-03-28)


### Bug Fixes

* fix for fetching event type ids ([95770d7](https://github.com/flowcore-io/data-pump/commit/95770d794dbe177778b3c2fb6318601e6106d73e))

## [0.4.1](https://github.com/flowcore-io/data-pump/compare/v0.4.0...v0.4.1) (2025-03-27)


### Bug Fixes

* add fail for failing events ([96f67e4](https://github.com/flowcore-io/data-pump/commit/96f67e49650c8f81dbd65831ab77adca490bb353))
* update lock file ([1c12ce4](https://github.com/flowcore-io/data-pump/commit/1c12ce49cafee0f6ecf3d144b262b4fbda6c9d29))
* update SDK ([9dfe77a](https://github.com/flowcore-io/data-pump/commit/9dfe77a608f43791b953b233a9f99c9b8e615cb1))

## [0.4.0](https://github.com/flowcore-io/data-pump/compare/v0.3.5...v0.4.0) (2025-03-26)


### Features

* poller notifier and failedHandler ([e93cf5b](https://github.com/flowcore-io/data-pump/commit/e93cf5ba37f5236d21a7fc9722795fa8f563f97b))

## [0.3.5](https://github.com/flowcore-io/data-pump/compare/v0.3.4...v0.3.5) (2025-03-26)


### Bug Fixes

* was starting at wrong bucket ([542fa8e](https://github.com/flowcore-io/data-pump/commit/542fa8e73ddcb0ef4d4c85ba95d88a693149cc5e))

## [0.3.4](https://github.com/flowcore-io/data-pump/compare/v0.3.3...v0.3.4) (2025-03-24)


### Bug Fixes

* timebuckets fetch fix ([b3df2fd](https://github.com/flowcore-io/data-pump/commit/b3df2fd529415e978f5143c9b7ffd5eea68130f2))

## [0.3.3](https://github.com/flowcore-io/data-pump/compare/v0.3.2...v0.3.3) (2025-03-24)


### Bug Fixes

* fix stopat ([54e3aa0](https://github.com/flowcore-io/data-pump/commit/54e3aa0c2fb73b278d3de3299872c7b726de12dc))
* update lock file ([6682c5b](https://github.com/flowcore-io/data-pump/commit/6682c5bb9157c4e60a63a5c8b0b6d94f65926d57))
* upgrade flowcore sdk ([29a65f8](https://github.com/flowcore-io/data-pump/commit/29a65f8ea7a70b91b4c20df00b67b60d73a5557d))

## [0.3.2](https://github.com/flowcore-io/data-pump/compare/v0.3.1...v0.3.2) (2025-03-24)


### Bug Fixes

* fix for waitForBufferEmpty ([e6c6463](https://github.com/flowcore-io/data-pump/commit/e6c64639ed4a6b5e9b47921185c26d6eea03792b))
* update readme ([c9416a8](https://github.com/flowcore-io/data-pump/commit/c9416a8882617c4b4c0ddda714d82906321b85ca))

## [0.3.1](https://github.com/flowcore-io/data-pump/compare/v0.3.0...v0.3.1) (2025-03-20)


### Bug Fixes

* fix stopat ([6586132](https://github.com/flowcore-io/data-pump/commit/6586132e920cdd68b8450c4bb631fef394a284f6))
* fix stopat ([fabb15d](https://github.com/flowcore-io/data-pump/commit/fabb15d616c34340ef4928fa7a1828bc57b8cdd0))

## [0.3.0](https://github.com/flowcore-io/data-pump/compare/v0.2.1...v0.3.0) (2025-03-19)


### Features

* new data pump ([ead3bca](https://github.com/flowcore-io/data-pump/commit/ead3bca138a38df06f9eb306da6c27de5a5d2b39))


### Bug Fixes

* changes ([ca9b28b](https://github.com/flowcore-io/data-pump/commit/ca9b28b7cfd0e9c110fdc42c0f07771215516702))
* diverse fixes ([4f8928d](https://github.com/flowcore-io/data-pump/commit/4f8928dbabe8460290ec44abe49d045952207188))
* run npm validate last ([f5ca2dd](https://github.com/flowcore-io/data-pump/commit/f5ca2dd8c9571b334f30371083b2df499d1e79bf))
* set timer type to any ([846bb71](https://github.com/flowcore-io/data-pump/commit/846bb7188df2be9af7343d66e10fb90ff654746b))
* update lock file ([d888794](https://github.com/flowcore-io/data-pump/commit/d8887940f16fff7e3357651ceafbc5530f6045c6))

## [0.2.1](https://github.com/flowcore-io/data-pump/compare/v0.2.0...v0.2.1) (2025-02-20)


### Bug Fixes

* remove usage of console ([29f747c](https://github.com/flowcore-io/data-pump/commit/29f747c8ec0f41ab39766df9ef25a8b6fcf6fc91))

## [0.2.0](https://github.com/flowcore-io/data-pump/compare/v0.1.11...v0.2.0) (2025-02-20)


### Features

* remove time-uuid and cassandra driver util and use package ([3b35efa](https://github.com/flowcore-io/data-pump/commit/3b35efa912f430d6404ce30500b7582a2e200526))


### Bug Fixes

* logging changes ([5ac7fa3](https://github.com/flowcore-io/data-pump/commit/5ac7fa3daba5876ea2194c3bb87c2a5819c32159))

## [0.1.11](https://github.com/flowcore-io/data-pump/compare/v0.1.10...v0.1.11) (2025-02-19)


### Bug Fixes

* fix for stop at ([efded7a](https://github.com/flowcore-io/data-pump/commit/efded7ad473e9b533378eb0b0c629ca7805ba2e4))

## [0.1.10](https://github.com/flowcore-io/data-pump/compare/v0.1.9...v0.1.10) (2025-02-19)


### Bug Fixes

* add stop at option ([e0d90eb](https://github.com/flowcore-io/data-pump/commit/e0d90eb48dea096ee8cc9602b9b3acf9a706d7f8))

## [0.1.9](https://github.com/flowcore-io/data-pump/compare/v0.1.8...v0.1.9) (2025-02-19)


### Bug Fixes

* add getDate to time uuid util ([03d7d2e](https://github.com/flowcore-io/data-pump/commit/03d7d2eb8d621368aa08ade148dea7e4561e90e1))

## [0.1.8](https://github.com/flowcore-io/data-pump/compare/v0.1.7...v0.1.8) (2025-02-19)


### Bug Fixes

* add return types to uuid utils ([a0c56e8](https://github.com/flowcore-io/data-pump/commit/a0c56e8d0dd1c9bb27b61e6d27163fa8d16f414a))
* export time uuid util ([b08cc80](https://github.com/flowcore-io/data-pump/commit/b08cc80a9d7ae78dad027a8f370c7af9854acbf0))

## [0.1.7](https://github.com/flowcore-io/data-pump/compare/v0.1.6...v0.1.7) (2025-02-17)


### Bug Fixes

* rename to maxRedeliveryCount ([5ad7484](https://github.com/flowcore-io/data-pump/commit/5ad74848f55e60f37a4a29b40641d72ae9d8596c))

## [0.1.6](https://github.com/flowcore-io/data-pump/compare/v0.1.5...v0.1.6) (2025-02-17)


### Bug Fixes

* add onEventsFail ([00c59ff](https://github.com/flowcore-io/data-pump/commit/00c59ffae41dd64260e99bb439da553865bc5c5b))
* set onFailedEvents ([09f8015](https://github.com/flowcore-io/data-pump/commit/09f8015e2171c587f3e23edd44313cdebe1fcc4f))
* update readme ([b078763](https://github.com/flowcore-io/data-pump/commit/b078763a77994a701929500ac8c09fff1629b941))

## [0.1.5](https://github.com/flowcore-io/data-pump/compare/v0.1.4...v0.1.5) (2025-02-14)


### Bug Fixes

* add type ([a59707c](https://github.com/flowcore-io/data-pump/commit/a59707c52c735acb2c39c9a106698d609eb76a4a))

## [0.1.4](https://github.com/flowcore-io/data-pump/compare/v0.1.3...v0.1.4) (2025-02-14)


### Bug Fixes

* changes ([42426c5](https://github.com/flowcore-io/data-pump/commit/42426c5554fae40586fbd7508c52719d1bbe5808))
* fix type ([114d42e](https://github.com/flowcore-io/data-pump/commit/114d42e492de12c6af4c73c5469914bba8d4f7c3))
* update lock file ([0afeb02](https://github.com/flowcore-io/data-pump/commit/0afeb02c631e80c9fe9cd3bc80fb83d0a72dbbdb))

## [0.1.3](https://github.com/flowcore-io/data-pump/compare/v0.1.2...v0.1.3) (2025-02-13)


### Bug Fixes

* fix statemanager when buffer is empty ([9e6b5b6](https://github.com/flowcore-io/data-pump/commit/9e6b5b6f7806b2c294faceaaf2b49141e51231dc))

## [0.1.2](https://github.com/flowcore-io/data-pump/compare/v0.1.1...v0.1.2) (2025-02-12)


### Bug Fixes

* force version ([31bbc75](https://github.com/flowcore-io/data-pump/commit/31bbc75c9173bff7c3db18ecb244103e84e152e1))

## [0.1.1](https://github.com/flowcore-io/data-pump/compare/v0.1.0...v0.1.1) (2025-02-12)


### Bug Fixes

* new version ([15d41c9](https://github.com/flowcore-io/data-pump/commit/15d41c907a105d8b052ace3b8b6e5064b3f7c4e6))

## [0.1.0](https://github.com/flowcore-io/data-pump/compare/v0.0.1...v0.1.0) (2025-02-12)


### Features

* first version ([345e3ee](https://github.com/flowcore-io/data-pump/commit/345e3ee17067080a6f68cbb5819bfd99edfccdc1))


### Bug Fixes

* add declaration file for timeuuid ([1e98f13](https://github.com/flowcore-io/data-pump/commit/1e98f137a45e79b45fefbfb393bf58f772e293ce))
* add example test file ([1611ae8](https://github.com/flowcore-io/data-pump/commit/1611ae8e35a859c8aced6586c8addbec6d334f3c))
* update deno lock file ([9911fc2](https://github.com/flowcore-io/data-pump/commit/9911fc2645cd4c2e29dd8502e65feea4fccec6e7))
* update readme ([a8a1f22](https://github.com/flowcore-io/data-pump/commit/a8a1f229aeeb4742ce6da52fba29882376b3bd15))
* use alternative to cassandra uuid ([d13b293](https://github.com/flowcore-io/data-pump/commit/d13b293450e9d3f9db9f9f2466ea84b0ea5e40f1))
* version ([eae0481](https://github.com/flowcore-io/data-pump/commit/eae0481864963a5de0b18b5d44bbf5acd45609d4))
