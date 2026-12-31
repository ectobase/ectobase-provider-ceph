# Changelog

## 0.1.0 (2026-12-31)


### ⚠ BREAKING CHANGES

* **krbdplugin:** the plugin's state has version 7. Drain and restart a host when its plugin is updated.
* **chart:** volumeprovider.secretAccess is no longer read. List the namespaces in volumeprovider.secretNamespaces or bind the role in each of them.

### Features

* **chart:** give the right to read pull Secrets for each namespace only ([d2471e3](https://github.com/ectobase/ectobase-provider-ceph/commit/d2471e31ea32b886a2c2af36479472e829f38cbd))
* **chart:** the metrics port of the volumeprovider has a name ([8cc6f9d](https://github.com/ectobase/ectobase-provider-ceph/commit/8cc6f9d09935d13395106f747b9d29fbd61d2d1a))
* **cmd:** --help lists the flags ([b885376](https://github.com/ectobase/ectobase-provider-ceph/commit/b885376453be07051ca1e60654ed4ea2b457439e))
* **deploy:** a udev rule that keeps the host off the guests' disks ([cf47594](https://github.com/ectobase/ectobase-provider-ceph/commit/cf475949157e0bd25fb0d976b99771353dfc26a5))
* **krbdplugin:** forget what is over once a later epoch is staged ([3302ce8](https://github.com/ectobase/ectobase-provider-ceph/commit/3302ce8aa22f805a0f96370e257e752f33cb63f9))
* **krbdplugin:** say how long the steps of an Unstage and a Promote took ([eec2711](https://github.com/ectobase/ectobase-provider-ceph/commit/eec2711f2d8d94d4d59d040ca7545ae808882364))
* **volumeplugin:** install the udev rule for the guests' disks ([5750827](https://github.com/ectobase/ectobase-provider-ceph/commit/57508272ff55a4cb1a9a2510d1203e52924dd85b))
* **volumeplugin:** remove what the host put on a disk before letting go ([28db230](https://github.com/ectobase/ectobase-provider-ceph/commit/28db2303d6939234c6ef9229a30e2a004c314776))


### Bug Fixes

* keep a deleted volume until its VM lets it go ([#10](https://github.com/ectobase/ectobase-provider-ceph/issues/10)) ([98f19b7](https://github.com/ectobase/ectobase-provider-ceph/commit/98f19b7fb995d127ec72341804ed2aa97bd82e31))
* read the Fences of a core that names each interface ([#11](https://github.com/ectobase/ectobase-provider-ceph/issues/11)) ([2ead0c6](https://github.com/ectobase/ectobase-provider-ceph/commit/2ead0c63e19ab977016b7e8cdebf4c8b960fb838))
* **volumeplugin:** let go of a disk that somebody on the host reads ([cdb753d](https://github.com/ectobase/ectobase-provider-ceph/commit/cdb753d4fdf472ec6b7288cf44b3071d4b3bc102))
* **volumeplugin:** tell udev to leave the disks alone ([d075aea](https://github.com/ectobase/ectobase-provider-ceph/commit/d075aeaa8de5ec56e5f4e3ebc4e76eff471d9623))
* **volumeplugin:** the help of --endpoint names core's --plugin-dir ([36d0563](https://github.com/ectobase/ectobase-provider-ceph/commit/36d0563e91118b1e9cc7b6d65b34a5b527700e38))
* **volumeprovider:** --blocklist-duration says what ends a fenced client's block ([f64202a](https://github.com/ectobase/ectobase-provider-ceph/commit/f64202ab439886084d7d5333fe369b918f359838))
* **volumeprovider:** be alive while Ceph is away at the start ([f186df9](https://github.com/ectobase/ectobase-provider-ceph/commit/f186df92cdc5a2caaf07a7893aacca2c4528f588))
* **volumeprovider:** never grow a disk that a VM may write to ([9ca7573](https://github.com/ectobase/ectobase-provider-ceph/commit/9ca7573d9bfbbe4fe1ed34f302fcfe48b7eaea67))
* **volumeprovider:** set the auditor before it runs ([911bc51](https://github.com/ectobase/ectobase-provider-ceph/commit/911bc51631c710ccf72a4c0e639e658120a6280f))


### Dependencies

* move core to 57ae35e5f03e ([ffe3173](https://github.com/ectobase/ectobase-provider-ceph/commit/ffe317329cbf02493191862e0edcb770ec1e01fc))
* move core to 5ad083ff95b9 ([8c59f54](https://github.com/ectobase/ectobase-provider-ceph/commit/8c59f5404c6274bac4cdefcf548f9922d198747e))
* move core to b01020969d9e ([7e9627a](https://github.com/ectobase/ectobase-provider-ceph/commit/7e9627a4857010a50f18b30d1fc6f2193f75ad38))
* update module go.opentelemetry.io/otel/exporters/otlp/otlptrace to v1.48.0 [security] ([#12](https://github.com/ectobase/ectobase-provider-ceph/issues/12)) ([28ad230](https://github.com/ectobase/ectobase-provider-ceph/commit/28ad230744431abf14594eba8ed045d8ce00546d))
* update module go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracegrpc to v1.48.0 [security] ([#13](https://github.com/ectobase/ectobase-provider-ceph/issues/13)) ([e2cb349](https://github.com/ectobase/ectobase-provider-ceph/commit/e2cb34915e4ec005483c2857ef1d154d4481ab8a))
* update the go modules ([#6](https://github.com/ectobase/ectobase-provider-ceph/issues/6)) ([f3fae8e](https://github.com/ectobase/ectobase-provider-ceph/commit/f3fae8e4b651b50cb76506e49f758ed5d2514d87))
