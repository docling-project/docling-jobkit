## [v3.11.0](https://github.com/docling-project/docling-jobkit/releases/tag/v3.11.0) - 2026-12-14

### Feature

* Add extraction task execution ([#249](https://github.com/docling-project/docling-jobkit/issues/249)) ([`9f29d46`](https://github.com/docling-project/docling-jobkit/commit/9f29d464158e2485592fd2eeff73b690e28549a4))
* **manager:** ASR presets for audio and video inputs ([#286](https://github.com/docling-project/docling-jobkit/issues/286)) ([`48e641e`](https://github.com/docling-project/docling-jobkit/commit/48e641e86c1ce19da9a3424578a2964a817111c4))

### Fix

* Require explicit credentials in task sources and targets ([#309](https://github.com/docling-project/docling-jobkit/issues/309)) ([`d710f44`](https://github.com/docling-project/docling-jobkit/commit/d710f444160340677d0bdc109bd982716dfcbf17))

## [v3.10.1](https://github.com/docling-project/docling-jobkit/releases/tag/v3.10.1) - 2026-12-10

### Fix

* Apply the private-address check to jobkit's own HTTP source requests ([#295](https://github.com/docling-project/docling-jobkit/issues/295)) ([`52157b8`](https://github.com/docling-project/docling-jobkit/commit/52157b8c7df8f5c3bfbf1c32ff7f496953e3ad62))

### Documentation

* Add AGENTS.md with guidance for AI coding agents ([#301](https://github.com/docling-project/docling-jobkit/issues/301)) ([`a4e41eb`](https://github.com/docling-project/docling-jobkit/commit/a4e41eb2187bd022db6def3ec7c545b54e264570))

## [v3.10.0](https://github.com/docling-project/docling-jobkit/releases/tag/v3.10.0) - 2026-11-23

### Feature

* Name single-document zip results after the source ([#283](https://github.com/docling-project/docling-jobkit/issues/283)) ([`dd1b295`](https://github.com/docling-project/docling-jobkit/commit/dd1b295d39bf9c1fc45f8e395409da9eb6b522a7))
* **service:** Let the server choose the default pipeline ([#272](https://github.com/docling-project/docling-jobkit/issues/272)) ([`4e3d337`](https://github.com/docling-project/docling-jobkit/commit/4e3d3375a1fb477f0504566200173336497523a3))

### Fix

* **manager:** Keep the inline images of HTML inputs ([#290](https://github.com/docling-project/docling-jobkit/issues/290)) ([`a67355c`](https://github.com/docling-project/docling-jobkit/commit/a67355c58d9f3c89ecde86832a09995459a3f0ff))
* Keep in-body referenced images inside the task work directory ([#289](https://github.com/docling-project/docling-jobkit/issues/289)) ([`9dbea9e`](https://github.com/docling-project/docling-jobkit/commit/9dbea9e22dd9a71f6b5ccbe7f89bfb64c0d5d8fc))
* Normalize and clamp page_range options to safe integer bounds ([#282](https://github.com/docling-project/docling-jobkit/issues/282)) ([`f547ec6`](https://github.com/docling-project/docling-jobkit/commit/f547ec663403833f64347f5870f845e3ae9164df))
* Keep RQ enqueue from blocking the API event loop ([#280](https://github.com/docling-project/docling-jobkit/issues/280)) ([`5c70c16`](https://github.com/docling-project/docling-jobkit/commit/5c70c165b112989754bd3041eb73b254d74ca080))

## [v3.9.1](https://github.com/docling-project/docling-jobkit/releases/tag/v3.9.1) - 2026-10-22

### Fix

* **manager:** Apply request options to EPUB conversions ([#276](https://github.com/docling-project/docling-jobkit/issues/276)) ([`d7d44ed`](https://github.com/docling-project/docling-jobkit/commit/d7d44ed8f721647810f984263fe425c440572916))
* Reconnect the RQ worker heartbeat after a failed write ([#279](https://github.com/docling-project/docling-jobkit/issues/279)) ([`f409197`](https://github.com/docling-project/docling-jobkit/commit/f409197915b8b7d3681274f5ddd05a34320acda8))
* Revalidate idle Redis connections in RQ pools ([#278](https://github.com/docling-project/docling-jobkit/issues/278)) ([`1e667b3`](https://github.com/docling-project/docling-jobkit/commit/1e667b3fb699b4477196098c5fdb207761590048))

## [v3.9.0](https://github.com/docling-project/docling-jobkit/releases/tag/v3.9.0) - 2026-10-20

### Feature

* Down-project produced DoclingDocument to client-requested version ([#224](https://github.com/docling-project/docling-jobkit/issues/224)) ([`fefffce`](https://github.com/docling-project/docling-jobkit/commit/fefffcee93ad19c714e02d26d6e0f8257dacdaa1))

### Fix

* **ray:** Make tenant discovery and metrics reads independent of keyspace size ([#271](https://github.com/docling-project/docling-jobkit/issues/271)) ([`92d96bc`](https://github.com/docling-project/docling-jobkit/commit/92d96bcddcb363798a4f92f526f3e43562635f4a))
* **ray:** Drop invalid queued tasks instead of blocking the tenant queue ([#270](https://github.com/docling-project/docling-jobkit/issues/270)) ([`13972ca`](https://github.com/docling-project/docling-jobkit/commit/13972caa839939cd8fd9f9baa73c94f2619cb8a4))

## [v3.8.2](https://github.com/docling-project/docling-jobkit/releases/tag/v3.8.2) - 2026-10-13

### Fix

* **manager:** Honor default preset in legacy table-structure path ([#256](https://github.com/docling-project/docling-jobkit/issues/256)) ([`e955fc1`](https://github.com/docling-project/docling-jobkit/commit/e955fc1f3f0a353144350459e5f4d982c5c8c49a))
* **rq:** Pass the job timeout as job_timeout so rq applies it ([#262](https://github.com/docling-project/docling-jobkit/issues/262)) ([`d2d30e4`](https://github.com/docling-project/docling-jobkit/commit/d2d30e44bca9930cb95feb8adfa6a3db43d77699))
* **ray:** Enforce timeouts by cancelling abandoned conversions ([#264](https://github.com/docling-project/docling-jobkit/issues/264)) ([`02e287c`](https://github.com/docling-project/docling-jobkit/commit/02e287ca20c0fc8d991e19c698e0966d7e083d1a))

## [v3.8.1](https://github.com/docling-project/docling-jobkit/releases/tag/v3.8.1) - 2026-10-01

### Fix

* Fix for connectors using static defined class instead of dynamically created ([#263](https://github.com/docling-project/docling-jobkit/issues/263)) ([`8df293a`](https://github.com/docling-project/docling-jobkit/commit/8df293a306ecdf8f543220a03079a36770d6f512))

## [v3.8.0](https://github.com/docling-project/docling-jobkit/releases/tag/v3.8.0) - 2026-09-23

### Feature

* Add chart extraction preset and configuration support ([#250](https://github.com/docling-project/docling-jobkit/issues/250)) ([`2e565cd`](https://github.com/docling-project/docling-jobkit/commit/2e565cda6838bc14bc0007708419fa534e19f3d9))
* Use default credential chain for S3 ([#246](https://github.com/docling-project/docling-jobkit/issues/246)) ([`10b9e2b`](https://github.com/docling-project/docling-jobkit/commit/10b9e2b31e657f83d8ef68d5a19a1c683eea2279))

### Fix

* Use plain-text serializer for text exports ([#255](https://github.com/docling-project/docling-jobkit/issues/255)) ([`f37b18a`](https://github.com/docling-project/docling-jobkit/commit/f37b18a98c5329da92d8549c9c5c0fa45ba86873))
* **rq:** Clean up orphaned jobs from StartedJobRegistry ([#238](https://github.com/docling-project/docling-jobkit/issues/238)) ([`11f0631`](https://github.com/docling-project/docling-jobkit/commit/11f0631f455f9d054276deedead6cd4bef144e86))
* **rq:** Keep the worker's failure reason for a task already marked FAILURE ([#252](https://github.com/docling-project/docling-jobkit/issues/252)) ([`a1f828d`](https://github.com/docling-project/docling-jobkit/commit/a1f828dfa30ddd6b609016d427d8b57ab02c7922))

## [v3.7.0](https://github.com/docling-project/docling-jobkit/releases/tag/v3.7.0) - 2026-09-17

### Feature

* **ray:** Application metrics ([#242](https://github.com/docling-project/docling-jobkit/issues/242)) ([`ad67ba6`](https://github.com/docling-project/docling-jobkit/commit/ad67ba687db3a644867aa3c9da69429ab80db5ec))
* Box connector ([#243](https://github.com/docling-project/docling-jobkit/issues/243)) ([`e800d71`](https://github.com/docling-project/docling-jobkit/commit/e800d71aed9cc8184e44c39f84e7902fedcde386))

## [v3.6.0](https://github.com/docling-project/docling-jobkit/releases/tag/v3.6.0) - 2026-09-15

### Feature

* Databricks volumes ([#247](https://github.com/docling-project/docling-jobkit/issues/247)) ([`8068311`](https://github.com/docling-project/docling-jobkit/commit/8068311d38fa1c92e909c432c17bbd115e3d8852))
* Adds region support for s3 connector ([#248](https://github.com/docling-project/docling-jobkit/issues/248)) ([`028c8e0`](https://github.com/docling-project/docling-jobkit/commit/028c8e02071c74ca0bbc6266eaea88e44e7d81a0))

### Fix

* **manager:** Point default_code_formula_preset at a real Docling preset (#230) ([#233](https://github.com/docling-project/docling-jobkit/issues/233)) ([`5ce0ede`](https://github.com/docling-project/docling-jobkit/commit/5ce0ede2b37ad5eafc5178de61404c372ba49c67))
* Honor md_compact_tables when exporting markdown ([#239](https://github.com/docling-project/docling-jobkit/issues/239)) ([`4054edb`](https://github.com/docling-project/docling-jobkit/commit/4054edbc8d84cb1798c3c6e9d4d7f2acb40acd40))

## [v3.5.0](https://github.com/docling-project/docling-jobkit/releases/tag/v3.5.0) - 2026-09-01

### Feature

* **ray:** Add terminal task completion callbacks ([#221](https://github.com/docling-project/docling-jobkit/issues/221)) ([`c7cb97d`](https://github.com/docling-project/docling-jobkit/commit/c7cb97df83e8f12733206aabc8b31750cb124429))
* Add Azure Blob presigned artifact storage ([#204](https://github.com/docling-project/docling-jobkit/issues/204)) ([`2f89084`](https://github.com/docling-project/docling-jobkit/commit/2f890847c00ea8d88c3383b1238c2f29fbe449f0))

### Fix

* **ray:** Prevent tenant limit counter races ([#240](https://github.com/docling-project/docling-jobkit/issues/240)) ([`b75b78d`](https://github.com/docling-project/docling-jobkit/commit/b75b78d71fe8e4836c4818a87415348f1d643ed6))
* **results_processor:** Key artifacts by basename, not by source path (#229) ([#234](https://github.com/docling-project/docling-jobkit/issues/234)) ([`0060845`](https://github.com/docling-project/docling-jobkit/commit/006084530b2c9a114f8d92f6265fdb69641453af))
* **manager:** Register the configured default VLM preset under its own id ([#235](https://github.com/docling-project/docling-jobkit/issues/235)) ([`0571dbc`](https://github.com/docling-project/docling-jobkit/commit/0571dbc4c835f5e305a2c66b4cb17d7c31087552))
* **local_path:** Enforce max_file_size before reading the file ([#232](https://github.com/docling-project/docling-jobkit/issues/232)) ([`cc0f91b`](https://github.com/docling-project/docling-jobkit/commit/cc0f91b348ca827c99a29b08e51bed17680b7cd5))
* **manager:** Register the built-in presets that no allow-list is meant to exclude (#230) ([#236](https://github.com/docling-project/docling-jobkit/issues/236)) ([`8bade50`](https://github.com/docling-project/docling-jobkit/commit/8bade503803377a41a20afff25d27777cd9651a4))

## [v3.4.0](https://github.com/docling-project/docling-jobkit/releases/tag/v3.4.0) - 2026-08-20

### Feature

* **rq:** Make the RQ job timeout configurable ([#227](https://github.com/docling-project/docling-jobkit/issues/227)) ([`0cda962`](https://github.com/docling-project/docling-jobkit/commit/0cda962c2b09ee549f6d6f7d0a9894c75dc2f8ee))
* Kafka chunk target ([#222](https://github.com/docling-project/docling-jobkit/issues/222)) ([`958a8c7`](https://github.com/docling-project/docling-jobkit/commit/958a8c76e439de210c6a12d559d6d93c48648539))

### Fix

* Map threaded docling-parse backend for Standard and VLM pipelines ([#228](https://github.com/docling-project/docling-jobkit/issues/228)) ([`2584d44`](https://github.com/docling-project/docling-jobkit/commit/2584d44504299b001d1848c2821538c369533672))
* Make nvidia default provider in models.py. ([#223](https://github.com/docling-project/docling-jobkit/issues/223)) ([`5b9a8b5`](https://github.com/docling-project/docling-jobkit/commit/5b9a8b5581913ce4eb922f874ffc8dd3dc13d0dd))
* Serialization of custom options ([#220](https://github.com/docling-project/docling-jobkit/issues/220)) ([`36e4dca`](https://github.com/docling-project/docling-jobkit/commit/36e4dcae2efb6c548af5b826d2c820ba9ffb47a8))
* Reported expected doc count in callbacks ([#218](https://github.com/docling-project/docling-jobkit/issues/218)) ([`aa21f2f`](https://github.com/docling-project/docling-jobkit/commit/aa21f2f73f26e99f6635e44699addd860f316cd2))

## [v3.3.1](https://github.com/docling-project/docling-jobkit/releases/tag/v3.3.1) - 2026-08-06

### Fix

* Count of total docs in multiple connectors ([#216](https://github.com/docling-project/docling-jobkit/issues/216)) ([`c3c2079`](https://github.com/docling-project/docling-jobkit/commit/c3c2079ba349a120e2b6a46219b11af5fc0dd3ae))

## [v3.3.0](https://github.com/docling-project/docling-jobkit/releases/tag/v3.3.0) - 2026-08-06

### Feature

* Sharepoint connector ([#213](https://github.com/docling-project/docling-jobkit/issues/213)) ([`f80f461`](https://github.com/docling-project/docling-jobkit/commit/f80f4619e6bc231f3cfd640bd678d84c6b70c16c))
* **API:** Expose PDF heading-level inference in the service API ([#212](https://github.com/docling-project/docling-jobkit/issues/212)) ([`f384205`](https://github.com/docling-project/docling-jobkit/commit/f384205e3e8a9202b9af008512fde7cfdc749d9e))
* AstraDB connector ([#215](https://github.com/docling-project/docling-jobkit/issues/215)) ([`8a03ccc`](https://github.com/docling-project/docling-jobkit/commit/8a03ccccb5e05dfeabd24e2db7604087c510b851))

### Fix

* Propagate picture description/classification options to office formats ([#214](https://github.com/docling-project/docling-jobkit/issues/214)) ([`cd8e961`](https://github.com/docling-project/docling-jobkit/commit/cd8e96177e696ee6cec417a50fe2be06d165c4fa))

## [v3.2.0](https://github.com/docling-project/docling-jobkit/releases/tag/v3.2.0) - 2026-07-30

### Feature

* Add database targets, multi-targets and streaming chunk pipeline ([#206](https://github.com/docling-project/docling-jobkit/issues/206)) ([`5926d60`](https://github.com/docling-project/docling-jobkit/commit/5926d60213c1012e504b93fa59cbbe3841029b3b))

### Fix

* Allow custom model configs on multiproc CLI ([#210](https://github.com/docling-project/docling-jobkit/issues/210)) ([`477b433`](https://github.com/docling-project/docling-jobkit/commit/477b4336fce267513ebb90f9ea97add4d5a16e75))

## [v3.1.0](https://github.com/docling-project/docling-jobkit/releases/tag/v3.1.0) - 2026-07-24

### Feature

* Document_ids support for FileNet connector ([#208](https://github.com/docling-project/docling-jobkit/issues/208)) ([`94bbcc9`](https://github.com/docling-project/docling-jobkit/commit/94bbcc9c990b791348c8075c1afea0ce84999f0d))

### Fix

* Allow custom model configs on the CLI ([#209](https://github.com/docling-project/docling-jobkit/issues/209)) ([`c3bc5e5`](https://github.com/docling-project/docling-jobkit/commit/c3bc5e5f62bdb862ad4697d4c5481e02df8f9d99))

## [v3.0.0](https://github.com/docling-project/docling-jobkit/releases/tag/v3.0.0) - 2026-07-23

### Feature

* **connectors:** Support registry-backed plugin sources ([#205](https://github.com/docling-project/docling-jobkit/issues/205)) ([`3e7ad25`](https://github.com/docling-project/docling-jobkit/commit/3e7ad25f477658d932ad45da49e06af8fbed7364))

### Breaking

* support registry-backed plugin sources ([#205](https://github.com/docling-project/docling-jobkit/issues/205)) ([`3e7ad25`](https://github.com/docling-project/docling-jobkit/commit/3e7ad25f477658d932ad45da49e06af8fbed7364))

## [v2.1.0](https://github.com/docling-project/docling-jobkit/releases/tag/v2.1.0) - 2026-07-17

### Feature

* Google cloud storage connector ([#198](https://github.com/docling-project/docling-jobkit/issues/198)) ([`137ffa7`](https://github.com/docling-project/docling-jobkit/commit/137ffa79fe676ff9d4c234f3db4f07aff7fb0ed9))
* Add support to export doclang and dclx ([#197](https://github.com/docling-project/docling-jobkit/issues/197)) ([`31c8a35`](https://github.com/docling-project/docling-jobkit/commit/31c8a35385c3672fd36d372d18dbe785ba22f37b))
* Azure blob storage connector ([#196](https://github.com/docling-project/docling-jobkit/issues/196)) ([`d1c9e3d`](https://github.com/docling-project/docling-jobkit/commit/d1c9e3db0ca37950cc64fafcbb9aefadc5c06367))

### Fix

* Validate custom picture_description/vlm/code_formula presets ([#199](https://github.com/docling-project/docling-jobkit/issues/199)) ([`307af55`](https://github.com/docling-project/docling-jobkit/commit/307af554b981c34715f18d3c1f4a10e027fcbe62))

## [v2.0.0](https://github.com/docling-project/docling-jobkit/releases/tag/v2.0.0) - 2026-06-29

### Feature

* Removing legacy orchestrators ([#185](https://github.com/docling-project/docling-jobkit/issues/185)) ([`7cf953f`](https://github.com/docling-project/docling-jobkit/commit/7cf953ff905fdf2c1d269e10486e55464224b613))
* Unify CLI/Ray connector processing and add a pluggy connector plugin system ([#182](https://github.com/docling-project/docling-jobkit/issues/182)) ([`52a79ca`](https://github.com/docling-project/docling-jobkit/commit/52a79ca2fb76ce120919e219b169e76cdc1302af))

### Fix

* Guard task start transition before mutating Redis status ([#184](https://github.com/docling-project/docling-jobkit/issues/184)) ([`e9d66d1`](https://github.com/docling-project/docling-jobkit/commit/e9d66d17ec05a64181a0b51a672ce02b44d0f030))
* **ray:** Task-lifecycle metrics via monotonic Redis counters ([#181](https://github.com/docling-project/docling-jobkit/issues/181)) ([`a65608d`](https://github.com/docling-project/docling-jobkit/commit/a65608d7fd5493aa8cbd5fd1a1491cf8ebb8b418))
* Propagate structured failure categories into document error items ([#183](https://github.com/docling-project/docling-jobkit/issues/183)) ([`6e31f81`](https://github.com/docling-project/docling-jobkit/commit/6e31f81613c0ca03db9f89ca3d6c0b05befebb57))

### Breaking

* removing legacy orchestrators ([#185](https://github.com/docling-project/docling-jobkit/issues/185)) ([`7cf953f`](https://github.com/docling-project/docling-jobkit/commit/7cf953ff905fdf2c1d269e10486e55464224b613))

## [v1.24.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.24.0) - 2026-06-22

### Feature

* Carry document confidence through to service results ([#179](https://github.com/docling-project/docling-jobkit/issues/179)) ([`a499841`](https://github.com/docling-project/docling-jobkit/commit/a4998414a7677e8dea6f18d484a1083f25ffc071))

### Fix

* **rq:** Preserve Task.metadata in _get_task_from_rq_direct ([#180](https://github.com/docling-project/docling-jobkit/issues/180)) ([`7822a85`](https://github.com/docling-project/docling-jobkit/commit/7822a85833f779f89c27381aab186d718f94c221))
* Correctly treat input download failures in PDF slice path ([#177](https://github.com/docling-project/docling-jobkit/issues/177)) ([`124b301`](https://github.com/docling-project/docling-jobkit/commit/124b30109661fa1012c331c07b8ff7299e8b7a4a))

## [v1.23.1](https://github.com/docling-project/docling-jobkit/releases/tag/v1.23.1) - 2026-06-15

### Fix

* Surface S3 fan-out per-source failures as document-level failures ([#176](https://github.com/docling-project/docling-jobkit/issues/176)) ([`9e42d78`](https://github.com/docling-project/docling-jobkit/commit/9e42d78bdfb9d7ac30af5e20b7b10ee13b6b61c7))

## [v1.23.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.23.0) - 2026-06-12

### Feature

* Cap per-tenant in-flight converter units at max_concurrent_tasks ([#171](https://github.com/docling-project/docling-jobkit/issues/171)) ([`a5b1afa`](https://github.com/docling-project/docling-jobkit/commit/a5b1afa076915c78707444d2c3bf927a68e966e6))
* Expose max_replicas_per_node for coordinator and converter deployments ([#173](https://github.com/docling-project/docling-jobkit/issues/173)) ([`181afc2`](https://github.com/docling-project/docling-jobkit/commit/181afc2497dec8c13109eee5005556a6a4fa3ac7))

### Fix

* Correctly allow floating values for target_requests_per_replica ([#175](https://github.com/docling-project/docling-jobkit/issues/175)) ([`bf65865`](https://github.com/docling-project/docling-jobkit/commit/bf658654e06ad910115bc80386ea26858d445805))
* **ray:** Make Redis pub/sub subscriber resilient to idle socket_timeout and transient drops ([#174](https://github.com/docling-project/docling-jobkit/issues/174)) ([`ec528d4`](https://github.com/docling-project/docling-jobkit/commit/ec528d427a29a0917789145e1961007ffa1adbe8))

## [v1.22.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.22.0) - 2026-06-11

### Feature

* Enforce source size limits early in service paths ([#168](https://github.com/docling-project/docling-jobkit/issues/168)) ([`7cfe28b`](https://github.com/docling-project/docling-jobkit/commit/7cfe28b03652a5c6dcd47f5931dbf0ddfe4ce5ba))
* Introduce ConvertDocumentsOptions.include_page_images and align usage to be consistent ([#169](https://github.com/docling-project/docling-jobkit/issues/169)) ([`7aabe62`](https://github.com/docling-project/docling-jobkit/commit/7aabe624f734956b61f2d27ad85b4e9a7941bdec))
* Support max_num_elements in source iteration ([#165](https://github.com/docling-project/docling-jobkit/issues/165)) ([`53855fb`](https://github.com/docling-project/docling-jobkit/commit/53855fbb1ad71ab3185a08913f4fb86abe87ccb2))

### Fix

* Make Ray enqueue cheap by dropping per-request dispatcher health RPC ([#172](https://github.com/docling-project/docling-jobkit/issues/172)) ([`e1eb522`](https://github.com/docling-project/docling-jobkit/commit/e1eb522c15fe8d1a4171ba822150b7eadb0c65de))

## [v1.21.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.21.0) - 2026-06-09

### Feature

* Failure mode handling ([#164](https://github.com/docling-project/docling-jobkit/issues/164)) ([`76b368a`](https://github.com/docling-project/docling-jobkit/commit/76b368a6b2af9a3a0735d06bc2fdd608b54dd488))
* Support pre-signed URL targets, S3 batch inputs and output ([#157](https://github.com/docling-project/docling-jobkit/issues/157)) ([`f108cdb`](https://github.com/docling-project/docling-jobkit/commit/f108cdb910990ce11538d0780d6094bbf1b25120))
* RQOrchestrator support for shared Redis ([#159](https://github.com/docling-project/docling-jobkit/issues/159)) ([`9d0f2a3`](https://github.com/docling-project/docling-jobkit/commit/9d0f2a36573ce6ae5187eae87878fc46fc4b6d79))

### Fix

* Declare variable before opening image. ([#162](https://github.com/docling-project/docling-jobkit/issues/162)) ([`4925655`](https://github.com/docling-project/docling-jobkit/commit/49256551c7ae35965128755de74ab9361c4afb8f))

## [v1.20.1](https://github.com/docling-project/docling-jobkit/releases/tag/v1.20.1) - 2026-06-01

### Fix

* **ray:** Attach to existing serve app before deploy for readiness recovery ([#158](https://github.com/docling-project/docling-jobkit/issues/158)) ([`2a84758`](https://github.com/docling-project/docling-jobkit/commit/2a847585440743b691d6a588f67ee53e51f0d35c))

## [v1.20.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.20.0) - 2026-05-21

### Feature

* Add callback document metadata ([#153](https://github.com/docling-project/docling-jobkit/issues/153)) ([`83f7e5a`](https://github.com/docling-project/docling-jobkit/commit/83f7e5a5a02fe989cd5d19cbdd56612e4bf0c265))

## [v1.19.1](https://github.com/docling-project/docling-jobkit/releases/tag/v1.19.1) - 2026-05-20

### Fix

* Add RQ worker hooks and tracing support ([#152](https://github.com/docling-project/docling-jobkit/issues/152)) ([`4a8c697`](https://github.com/docling-project/docling-jobkit/commit/4a8c6978d1e2484ac2941baf10b512a18ca6e017))

## [v1.19.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.19.0) - 2026-05-20

### Feature

* Event-driven ray dispatcher ([#148](https://github.com/docling-project/docling-jobkit/issues/148)) ([`ec28a43`](https://github.com/docling-project/docling-jobkit/commit/ec28a432550dfc08c365788f1079b19b1f709ae5))
* PDF page slicing and concurrent processing for long docs ([#128](https://github.com/docling-project/docling-jobkit/issues/128)) ([`2ded0f0`](https://github.com/docling-project/docling-jobkit/commit/2ded0f05e01f7a940dba87f8f18ae13819f498db))
* Add Image Position References to Document Chunks ([#141](https://github.com/docling-project/docling-jobkit/issues/141)) ([`589c861`](https://github.com/docling-project/docling-jobkit/commit/589c861171baaa920cde3e68bb7269739e54f1a7))
* Implement file/ZIP export for chunking pipeline (support to_formats + ZipTarget) ([#140](https://github.com/docling-project/docling-jobkit/issues/140)) ([`b6b2e02`](https://github.com/docling-project/docling-jobkit/commit/b6b2e02a2d7762038335681b00b00087855d4b3e))

### Documentation

* **security:** Add GitHub Private Vulnerability Reporting ([#144](https://github.com/docling-project/docling-jobkit/issues/144)) ([`e94922a`](https://github.com/docling-project/docling-jobkit/commit/e94922a33387c6bfdb632bda833acf3088c3cc47))

## [v1.18.1](https://github.com/docling-project/docling-jobkit/releases/tag/v1.18.1) - 2026-05-07

### Fix

* Handling of picture classifier options ([#143](https://github.com/docling-project/docling-jobkit/issues/143)) ([`41ca07c`](https://github.com/docling-project/docling-jobkit/commit/41ca07cc862c52d7f2fb8b6c41a28c1d59f90e6f))
* Corrected the return datatype from dict to VlmConvertOptions; if request has vlm_pipeline_preset set ([#124](https://github.com/docling-project/docling-jobkit/issues/124)) ([`fe55d97`](https://github.com/docling-project/docling-jobkit/commit/fe55d971063e9336cd9b10fe4b91e440e1bdc258))
* **rq:** Suppress spurious shutdown errors from pub/sub listener ([#131](https://github.com/docling-project/docling-jobkit/issues/131)) ([`1a7d0a4`](https://github.com/docling-project/docling-jobkit/commit/1a7d0a4f97caf87ec353cfafece5280a899032e2))

## [v1.18.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.18.0) - 2026-04-24

### Feature

* Expose ray settings for scaledown control ([#127](https://github.com/docling-project/docling-jobkit/issues/127)) ([`1e9ed53`](https://github.com/docling-project/docling-jobkit/commit/1e9ed53115c080f8d7bb58d899255a0373c565a1))

## [v1.17.1](https://github.com/docling-project/docling-jobkit/releases/tag/v1.17.1) - 2026-04-17

### Fix

* Harden Ray dispatcher initialization, recovery, and execution leases ([#122](https://github.com/docling-project/docling-jobkit/issues/122)) ([`f147cc0`](https://github.com/docling-project/docling-jobkit/commit/f147cc09419198addef4c040ec270881dfa142be))

## [v1.17.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.17.0) - 2026-04-14

### Feature

* Move types required by client SDK to docling ([#121](https://github.com/docling-project/docling-jobkit/issues/121)) ([`2398dba`](https://github.com/docling-project/docling-jobkit/commit/2398dba3411e2bb08070155e920d462984775d9e))

### Fix

* Change verbose dispatcher logging to DEBUG level ([#120](https://github.com/docling-project/docling-jobkit/issues/120)) ([`81db3aa`](https://github.com/docling-project/docling-jobkit/commit/81db3aa815ab427fba7d48e84a69af85ab3e3091))

## [v1.16.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.16.0) - 2026-04-07

### Feature

* Add preset system for table structure configuration ([#119](https://github.com/docling-project/docling-jobkit/issues/119)) ([`7f6d8ce`](https://github.com/docling-project/docling-jobkit/commit/7f6d8ce293b1bccb14df5512b2f3d65c5f9012f1))

## [v1.15.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.15.0) - 2026-04-01

### Feature

* Add preset and custom_config for layout, picture classifier and ocr ([#114](https://github.com/docling-project/docling-jobkit/issues/114)) ([`65eca34`](https://github.com/docling-project/docling-jobkit/commit/65eca34d16da11e270f927941fdc5008bf979cf8))
* Control maximum concurrent redis requests to avoid pool exhaustion ([#112](https://github.com/docling-project/docling-jobkit/issues/112)) ([`bc27836`](https://github.com/docling-project/docling-jobkit/commit/bc2783681151e83feba2b0c5d5e444dcdee8759e))
* Add on_result_fetched() lifecycle hook with per-orchestrator consumed TTL ([#111](https://github.com/docling-project/docling-jobkit/issues/111)) ([`0448e03`](https://github.com/docling-project/docling-jobkit/commit/0448e03cba1e9a960da77c9ac6767a9b92c82866))
* Add Ray orchestrator with fair scheduling ([#110](https://github.com/docling-project/docling-jobkit/issues/110)) ([`bd2decd`](https://github.com/docling-project/docling-jobkit/commit/bd2decd36068493e322b68279280400d2f07f897))

## [v1.14.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.14.0) - 2026-03-23

### Feature

* Expose classification filters for picture description ([#105](https://github.com/docling-project/docling-jobkit/issues/105)) ([`72fb382`](https://github.com/docling-project/docling-jobkit/commit/72fb3826c0d491ce4669971eb3d180ac46e42a4c))

### Fix

* Wire code_formula_custom_config to pipeline options ([#109](https://github.com/docling-project/docling-jobkit/issues/109)) ([`3a38e28`](https://github.com/docling-project/docling-jobkit/commit/3a38e28adc685ccc0e75b5c610e7861f3c5b80d7))
* Watchdog: update the RQ job statusto FAILED and remove it from StartedJobRegistry ([#107](https://github.com/docling-project/docling-jobkit/issues/107)) ([`a242a66`](https://github.com/docling-project/docling-jobkit/commit/a242a66d639ce6e02c1aaa01d12117a9a7cadb04))

## [v1.13.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.13.0) - 2026-03-03

### Feature

* Callback system for document conversion progress tracking ([#103](https://github.com/docling-project/docling-jobkit/issues/103)) ([`d0d9c73`](https://github.com/docling-project/docling-jobkit/commit/d0d9c737aaaf96eea8fab0743ca0415cc04b0988))

### Fix

* Recover orphaned job status when worker pod is killed mid-execution ([#102](https://github.com/docling-project/docling-jobkit/issues/102)) ([`4738900`](https://github.com/docling-project/docling-jobkit/commit/4738900c8c9f272cfd022bdc5907ca1ec337e58a))

## [v1.12.1](https://github.com/docling-project/docling-jobkit/releases/tag/v1.12.1) - 2026-02-24

### Fix

* Configure `failure_ttl` for RQ failed jobs ([#101](https://github.com/docling-project/docling-jobkit/issues/101)) ([`49dd773`](https://github.com/docling-project/docling-jobkit/commit/49dd77386bdd80b02803f96fd38d6d5240f48ec1))

## [v1.12.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.12.0) - 2026-02-24

### Feature

* Allow setting maximum redis connections ([#100](https://github.com/docling-project/docling-jobkit/issues/100)) ([`e5f2e63`](https://github.com/docling-project/docling-jobkit/commit/e5f2e6337d4447edb62875cf1b6b467ce771516f))
* Propagate error messages from worker failures to Task model ([#98](https://github.com/docling-project/docling-jobkit/issues/98)) ([`4bf6f91`](https://github.com/docling-project/docling-jobkit/commit/4bf6f912faeb295433e432803438813ca1933769))

## [v1.11.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.11.0) - 2026-02-18

### Feature

* Expose layout and table kind options ([#95](https://github.com/docling-project/docling-jobkit/issues/95)) ([`2835f8c`](https://github.com/docling-project/docling-jobkit/commit/2835f8cc0577ce254712726b949b443f57b507af))
* Add preset-based configuration system for VLM pipelines with admin controls ([#92](https://github.com/docling-project/docling-jobkit/issues/92)) ([`091767f`](https://github.com/docling-project/docling-jobkit/commit/091767ff9d2d60800197fdba5f4a95bde5e6d0aa))

### Fix

* Use new pdf_backend ([#96](https://github.com/docling-project/docling-jobkit/issues/96)) ([`d7f713d`](https://github.com/docling-project/docling-jobkit/commit/d7f713dc5c508844b334ed9b0c285c08a6822324))
* Wrap notifier calls so they can't kill the pubsub loop ([#94](https://github.com/docling-project/docling-jobkit/issues/94)) ([`d3ef814`](https://github.com/docling-project/docling-jobkit/commit/d3ef8142381b0088a886917c273e1d88c1eb4c75))

## [v1.10.2](https://github.com/docling-project/docling-jobkit/releases/tag/v1.10.2) - 2026-02-13

### Fix

* Respect `abort_on_error` option ([#91](https://github.com/docling-project/docling-jobkit/issues/91)) ([`528df51`](https://github.com/docling-project/docling-jobkit/commit/528df51e26c2b83359374fc4664e01c3f8fe44e0))
* Do not require optional deps ([#89](https://github.com/docling-project/docling-jobkit/issues/89)) ([`c28233d`](https://github.com/docling-project/docling-jobkit/commit/c28233d0aa406692509a639745bb360c30523e23))

## [v1.10.1](https://github.com/docling-project/docling-jobkit/releases/tag/v1.10.1) - 2026-02-06

### Fix

* Docs typo ([#88](https://github.com/docling-project/docling-jobkit/issues/88)) ([`35ed93d`](https://github.com/docling-project/docling-jobkit/commit/35ed93d724f2a8f6a094ec9d98ea5788f7f9e2a7))

## [v1.10.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.10.0) - 2026-02-05

### Feature

* Add charts extraction ([#87](https://github.com/docling-project/docling-jobkit/issues/87)) ([`605d6ee`](https://github.com/docling-project/docling-jobkit/commit/605d6ee4e90d2ec6a2b0b51c0cd83aafeeb2b6e5))
* Implement clear_cache_task in RQ worker and invoke it on clear_converters ([#86](https://github.com/docling-project/docling-jobkit/issues/86)) ([`ded0ea3`](https://github.com/docling-project/docling-jobkit/commit/ded0ea396cf262d6c25b77efc3df588e49492122))

## [v1.9.1](https://github.com/docling-project/docling-jobkit/releases/tag/v1.9.1) - 2026-01-30

### Fix

* Disable un-requested parquet generation ([#85](https://github.com/docling-project/docling-jobkit/issues/85)) ([`dcee4ad`](https://github.com/docling-project/docling-jobkit/commit/dcee4ad86947327422eea3e65a2756d0e0b95fbe))

## [v1.9.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.9.0) - 2026-01-28

### Feature

* Python 3.14 support ([#71](https://github.com/docling-project/docling-jobkit/issues/71)) ([`5e25748`](https://github.com/docling-project/docling-jobkit/commit/5e257484a2a9a5f3002abe64c4e73600702cf7a4))
* Add local filesystem path processors for source and target ([#81](https://github.com/docling-project/docling-jobkit/issues/81)) ([`750b496`](https://github.com/docling-project/docling-jobkit/commit/750b496da180b70d607114cd899819afbbafc8bb))
* Docling-jobkit-multiproc cli running parallel subprocesses ([#80](https://github.com/docling-project/docling-jobkit/issues/80)) ([`ad08d41`](https://github.com/docling-project/docling-jobkit/commit/ad08d41a327bfe9063ff32bf57ed20fd3627cee7))
* Batching Support for Source Processors ([#79](https://github.com/docling-project/docling-jobkit/issues/79)) ([`f109e53`](https://github.com/docling-project/docling-jobkit/commit/f109e5362b9714655e862bbac29e6b6f2c1902a3))

### Fix

* Set result_ttl for RQ ([#83](https://github.com/docling-project/docling-jobkit/issues/83)) ([`e0d4b9a`](https://github.com/docling-project/docling-jobkit/commit/e0d4b9afe112939dffe9c2b7f558196195761507))
* Memory leak fixes in RQ and Local engines ([#82](https://github.com/docling-project/docling-jobkit/issues/82)) ([`f3c74d7`](https://github.com/docling-project/docling-jobkit/commit/f3c74d74aefd11bea0b8e11c5fec3512564e3219))

## [v1.8.1](https://github.com/docling-project/docling-jobkit/releases/tag/v1.8.1) - 2026-01-06

### Fix

* Isolate VLM pipeline options to avoid cache collisions ([#73](https://github.com/docling-project/docling-jobkit/issues/73)) ([`eaea195`](https://github.com/docling-project/docling-jobkit/commit/eaea1954170e4633f6d7e05048e3fe139b3157ca))

## [v1.8.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.8.0) - 2025-10-31

### Feature

* Expose new standard pipeline with threads and its parameters ([#70](https://github.com/docling-project/docling-jobkit/issues/70)) ([`b72f7f8`](https://github.com/docling-project/docling-jobkit/commit/b72f7f857938eb71d3a2a03419d95bc9bb2cbbe4))

## [v1.7.1](https://github.com/docling-project/docling-jobkit/releases/tag/v1.7.1) - 2025-10-30

### Fix

* Missing temperature parameter for vlm pipeline models ([#69](https://github.com/docling-project/docling-jobkit/issues/69)) ([`5b1914c`](https://github.com/docling-project/docling-jobkit/commit/5b1914c91c620681af75fa1d00e3cc230db5bfc4))

## [v1.7.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.7.0) - 2025-10-21

### Feature

* Use new docling auto-ocr ([#64](https://github.com/docling-project/docling-jobkit/issues/64)) ([`6d7a4d2`](https://github.com/docling-project/docling-jobkit/commit/6d7a4d23a532bb64397fb96559bcd8715ba3da78))

### Documentation

* Param typo ([#67](https://github.com/docling-project/docling-jobkit/issues/67)) ([`448abc2`](https://github.com/docling-project/docling-jobkit/commit/448abc29bba0c5eee09387c0621b40d2543c66f4))

## [v1.6.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.6.0) - 2025-10-03

### Feature

* Create connectors to import/export documents from/to Google Drive ([#62](https://github.com/docling-project/docling-jobkit/issues/62)) ([`08cf076`](https://github.com/docling-project/docling-jobkit/commit/08cf0768e995652620fe905de9803be7bcf6d7a9))
* **docling:** Update docling version with support for GraniteDocling ([#63](https://github.com/docling-project/docling-jobkit/issues/63)) ([`291b757`](https://github.com/docling-project/docling-jobkit/commit/291b757f50f92ae3da10facb50d6a967836ba583))
* Kubeflow pipeline using docling with remote inference server ([#57](https://github.com/docling-project/docling-jobkit/issues/57)) ([`2188b96`](https://github.com/docling-project/docling-jobkit/commit/2188b9699ac72c9ed6492a86eed0b619e5b5320a))

### Documentation

* Fix description of default table structure mode ([#58](https://github.com/docling-project/docling-jobkit/issues/58)) ([`0d88e9e`](https://github.com/docling-project/docling-jobkit/commit/0d88e9e36bb8406a9e0caa6eafd2dfe06576bdac))

## [v1.5.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.5.0) - 2025-09-08

### Feature

* Add chunking task ([#54](https://github.com/docling-project/docling-jobkit/issues/54)) ([`3b9b11c`](https://github.com/docling-project/docling-jobkit/commit/3b9b11cf9fc636da1cd8d4de89b59cf9e7b09d04))

### Fix

* Fixes name cleaning of doc on s3 for batching ([#55](https://github.com/docling-project/docling-jobkit/issues/55)) ([`9b7276c`](https://github.com/docling-project/docling-jobkit/commit/9b7276c1d5c69dd99dd5d0d4362ab718136a2dc5))
* Fix for parquet file generation with s3 connector and temporary storage ([#52](https://github.com/docling-project/docling-jobkit/issues/52)) ([`1180c07`](https://github.com/docling-project/docling-jobkit/commit/1180c07f41b731fa8b29d482c367fa72b7933f25))
* Fixing s3_connector scratch directory ([#51](https://github.com/docling-project/docling-jobkit/issues/51)) ([`74710d0`](https://github.com/docling-project/docling-jobkit/commit/74710d065cfebea60d00a6ef1305f4a397d294a1))

## [v1.4.1](https://github.com/docling-project/docling-jobkit/releases/tag/v1.4.1) - 2025-08-19

### Fix

* Propagate allow_external_plugins ([#50](https://github.com/docling-project/docling-jobkit/issues/50)) ([`46653a3`](https://github.com/docling-project/docling-jobkit/commit/46653a3fd60cfbe6baff2ed3a7ccc1d44dae39b4))

## [v1.4.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.4.0) - 2025-08-13

### Feature

* Add rq orchestrator ([#44](https://github.com/docling-project/docling-jobkit/issues/44)) ([`d7b1c40`](https://github.com/docling-project/docling-jobkit/commit/d7b1c40943303c25bcbf99b70a3cb9f93ed41165))

## [v1.3.1](https://github.com/docling-project/docling-jobkit/releases/tag/v1.3.1) - 2025-08-12

### Fix

* Selection logic for vlm providers ([#49](https://github.com/docling-project/docling-jobkit/issues/49)) ([`9054df1`](https://github.com/docling-project/docling-jobkit/commit/9054df1f327d5d61955baf903890adbffa3cbc0e))

## [v1.3.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.3.0) - 2025-08-06

### Feature

* Vlm models params ([#48](https://github.com/docling-project/docling-jobkit/issues/48)) ([`5b83c13`](https://github.com/docling-project/docling-jobkit/commit/5b83c13de74ef1a3e917c031716e9e242a2d276c))
* Expose table cell matching parameter ([#47](https://github.com/docling-project/docling-jobkit/issues/47)) ([`961c286`](https://github.com/docling-project/docling-jobkit/commit/961c286ee086ae3f739d8ca307bfe5fd39689489))
* Option to disable shared models between workers ([#46](https://github.com/docling-project/docling-jobkit/issues/46)) ([`7d652a5`](https://github.com/docling-project/docling-jobkit/commit/7d652a53df21606c9c94c718583a636689048919))

## [v1.2.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.2.0) - 2025-07-24

### Feature

* Add new task source and targets ([#42](https://github.com/docling-project/docling-jobkit/issues/42)) ([`b001914`](https://github.com/docling-project/docling-jobkit/commit/b00191407cf77444d3e0827e44c93a88c6dedaa5))

## [v1.1.1](https://github.com/docling-project/docling-jobkit/releases/tag/v1.1.1) - 2025-07-18

### Fix

* Thread-safe cache of converter options ([#43](https://github.com/docling-project/docling-jobkit/issues/43)) ([`cf12e47`](https://github.com/docling-project/docling-jobkit/commit/cf12e4795dba3184d59c2f513a70aa30a28eeacc))

## [v1.1.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.1.0) - 2025-07-14

### Feature

* Add task target options for docling-serve v1 ([#41](https://github.com/docling-project/docling-jobkit/issues/41)) ([`2633c96`](https://github.com/docling-project/docling-jobkit/commit/2633c96d363540858c7d775ed76206dda309426c))

## [v1.0.0](https://github.com/docling-project/docling-jobkit/releases/tag/v1.0.0) - 2025-07-07

### Feature

* Add and refactor orchestrator engines used in docling-serve ([#39](https://github.com/docling-project/docling-jobkit/issues/39)) ([`b9257ac`](https://github.com/docling-project/docling-jobkit/commit/b9257ac1afea9ddb2674c845ff680c3afa0e5f3e))

### Breaking

* Add and refactor orchestrator engines used in docling-serve ([#39](https://github.com/docling-project/docling-jobkit/issues/39)) ([`b9257ac`](https://github.com/docling-project/docling-jobkit/commit/b9257ac1afea9ddb2674c845ff680c3afa0e5f3e))

## [v0.2.0](https://github.com/docling-project/docling-jobkit/releases/tag/v0.2.0) - 2025-06-25

### Feature

* Add upload parquet and manifest files ([#25](https://github.com/docling-project/docling-jobkit/issues/25)) ([`ab7c04a`](https://github.com/docling-project/docling-jobkit/commit/ab7c04a908d68743c135913cf069041a3f9acb2b))

### Documentation

* How to run kfp pipeline manually ([#36](https://github.com/docling-project/docling-jobkit/issues/36)) ([`0a3b6d4`](https://github.com/docling-project/docling-jobkit/commit/0a3b6d491e93188a60ee4e71d0247eefe781bf2c))

## [v0.1.0](https://github.com/docling-project/docling-jobkit/releases/tag/v0.1.0) - 2025-05-13

### Feature

* Implements fix for the issue caused by passing batch list of objects are regular parameter ([#31](https://github.com/docling-project/docling-jobkit/issues/31)) ([`3f5e8b3`](https://github.com/docling-project/docling-jobkit/commit/3f5e8b3a76d35902bd558d1d10c3a2e66320a616))

### Fix

* Convert document exception handler ([#34](https://github.com/docling-project/docling-jobkit/issues/34)) ([`2c27c71`](https://github.com/docling-project/docling-jobkit/commit/2c27c71b75da98f04fccc7abc7ddc3a9a3afb0cd))
* Pinning of the new base image ([#32](https://github.com/docling-project/docling-jobkit/issues/32)) ([`1e068ea`](https://github.com/docling-project/docling-jobkit/commit/1e068ea8804e96bfe222906787d411b97743237e))
* Wrong indentation in convert_documents method ([#29](https://github.com/docling-project/docling-jobkit/issues/29)) ([`27bad5b`](https://github.com/docling-project/docling-jobkit/commit/27bad5b9159bd0fcb7c84be940416c6738c03b86))
* Add missing doc max size ([#27](https://github.com/docling-project/docling-jobkit/issues/27)) ([`89dd116`](https://github.com/docling-project/docling-jobkit/commit/89dd1169fe7a965a09f91b7e2ef4ceecb1236e71))
* Export pdf, check existing conversions ([#26](https://github.com/docling-project/docling-jobkit/issues/26)) ([`3e55ce9`](https://github.com/docling-project/docling-jobkit/commit/3e55ce999a07032f26c150c4d6a9080e22edc1f3))

## [v0.0.2](https://github.com/docling-project/docling-jobkit/releases/tag/v0.0.2) - 2025-04-16

### Fix

* CI and formatting ([#18](https://github.com/docling-project/docling-jobkit/issues/18)) ([`ca15f5f`](https://github.com/docling-project/docling-jobkit/commit/ca15f5f25632297efd05198d10ba19b5312d6b49))
