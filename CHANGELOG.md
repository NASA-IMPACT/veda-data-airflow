# Changelog

## [0.25.0-dev.2](https://github.com/team-odsi/veda-data-airflow/compare/v0.25.0-dev.1...v0.25.0-dev.2) (2026-12-18)


### Maintenance & Internal Tasks

* update GitHub org references from NASA-IMPACT to team-odsi ([82a008c](https://github.com/team-odsi/veda-data-airflow/commit/82a008c8afb4701077db72dfea225c84ae576fad))

## [0.25.0-dev.1](https://github.com/NASA-IMPACT/veda-data-airflow/compare/v0.25.0-dev...v0.25.0-dev.1) (2026-12-11)


### Bug Fixes

* update validate_config to have event param ([da03b23](https://github.com/NASA-IMPACT/veda-data-airflow/commit/da03b23fb36041bd619f322615d40b47da39fe8e))


### Maintenance & Internal Tasks

* **deps:** bump the pre-commit group across 1 directory with 3 updates ([#554](https://github.com/NASA-IMPACT/veda-data-airflow/issues/554)) ([e70fdfb](https://github.com/NASA-IMPACT/veda-data-airflow/commit/e70fdfb102c0865b012ec701518aa4630f40ed88))

## [0.25.0-dev](https://github.com/NASA-IMPACT/veda-data-airflow/compare/v0.24.0...v0.25.0-dev) (2026-12-07)


### Features

* refresh the catalog after a vector delete and wire FEATURES_API_URL ([a2a8250](https://github.com/NASA-IMPACT/veda-data-airflow/commit/a2a8250d693f10973679cd9f6ebf1f403660087c))
* refresh the Features API catalog after a vector ingest ([4ee6b58](https://github.com/NASA-IMPACT/veda-data-airflow/commit/4ee6b583e0d0cf95421d4dbbf35eb3054d619e42))
* refresh the Features API catalog after a vector ingest ([9f6081d](https://github.com/NASA-IMPACT/veda-data-airflow/commit/9f6081d8e8292d3cf3289520dc7c6e2732332765))
* send a Slack warning when the catalog refresh fails ([6ba8f0a](https://github.com/NASA-IMPACT/veda-data-airflow/commit/6ba8f0a0fe2f367b06d4bca4aea271d594dfab4f))


### Bug Fixes

* do not log the catalog returned by /refresh ([a620719](https://github.com/NASA-IMPACT/veda-data-airflow/commit/a6207195788ba40f7e2015aad33d29a68fe402e0))


### Maintenance & Internal Tasks

* add CODEOWNERS for veda-data-services ([635ce61](https://github.com/NASA-IMPACT/veda-data-airflow/commit/635ce612a11d030a1050a7a37b2725d4353a8181))
* address dependabot config review feedback ([1bb8092](https://github.com/NASA-IMPACT/veda-data-airflow/commit/1bb8092ad62fdd8a72f497728d20766a1fd04184))
* **deps:** bump certifi from 2025.1.31 to 2026.10.18 ([9e26efd](https://github.com/NASA-IMPACT/veda-data-airflow/commit/9e26efd403f20ce3dd70b67094ed194ff1b6cf4c))
* **deps:** bump fsspec from 2025.3.2 to 2026.9.0 ([5726a9f](https://github.com/NASA-IMPACT/veda-data-airflow/commit/5726a9f170694889ad0bdfd8047e17c62a9d4ec0))
* **deps:** bump setuptools from 78.1.0 to 84.1.0 ([6870c98](https://github.com/NASA-IMPACT/veda-data-airflow/commit/6870c98a05d68cde9500952dea9b3bda2ffdef95))
* **deps:** bump soupsieve from 2.6 to 4.0 ([1310c63](https://github.com/NASA-IMPACT/veda-data-airflow/commit/1310c63615289a9532ec48fbcca17558cde1c031))
* **deps:** bump the dev-tooling group across 1 directory with 6 updates ([16e4b1c](https://github.com/NASA-IMPACT/veda-data-airflow/commit/16e4b1c35dafca02d1620c1c68cc4200db188922))
* **deps:** bump urllib3 from 1.26.20 to 2.8.0 ([da6efd2](https://github.com/NASA-IMPACT/veda-data-airflow/commit/da6efd2b87c2816736bbb610a857d8646a5f6ae6))
* **deps:** bump werkzeug from 2.2.3 to 3.1.9 ([1653bc8](https://github.com/NASA-IMPACT/veda-data-airflow/commit/1653bc848e20ecbffa6ee707920b64fde330df88))
* group dependabot security updates and pin Airflow core ([1694e31](https://github.com/NASA-IMPACT/veda-data-airflow/commit/1694e31917dbd453e684cd04178425618593c56e))

## [0.24.0](https://github.com/NASA-IMPACT/veda-data-airflow/compare/v0.23.0-dev.2...v0.24.0) (2026-11-05)


### Features

* bump to 3.2.2 and add veda-data-airflow versioning ui ([67f2415](https://github.com/NASA-IMPACT/veda-data-airflow/commit/67f24159b143dce4d6c4ccf975f529aa54b1aa9f))


### Bug Fixes

* add better unified logging for vector ingest and config validation ([8d31f68](https://github.com/NASA-IMPACT/veda-data-airflow/commit/8d31f68fcbc8310b0b017074ddc7f15db183e4e1))
* add ignore to individual lines instead ([04fd6cd](https://github.com/NASA-IMPACT/veda-data-airflow/commit/04fd6cd949be6cfee926816491fae9e264f67e03))
* add tests to check webserver config ([d7f86bf](https://github.com/NASA-IMPACT/veda-data-airflow/commit/d7f86bf943e6e25ae1fb651ddecb79bfee465ed8))
* DAG Launcher promotion pipeline ([#580](https://github.com/NASA-IMPACT/veda-data-airflow/issues/580)) ([0e91631](https://github.com/NASA-IMPACT/veda-data-airflow/commit/0e916312aa4460df53fa347c18cee3adb3b80fb2))
* remove obsolete workflow logic ([#544](https://github.com/NASA-IMPACT/veda-data-airflow/issues/544)) ([f0bac50](https://github.com/NASA-IMPACT/veda-data-airflow/commit/f0bac50880460b474bd0a3d9ea3112f67cfdd8ef))
* spacing ([16173b8](https://github.com/NASA-IMPACT/veda-data-airflow/commit/16173b8f8f116fb983dd5a78d798660e5dd560bb))
* update variable name for clarity ([9b84efe](https://github.com/NASA-IMPACT/veda-data-airflow/commit/9b84efebe4b1a8d20c0e5a82e9428e80d3da4a10))
* webserver config oauth urls ([83eab6e](https://github.com/NASA-IMPACT/veda-data-airflow/commit/83eab6ee034728bedeee83e76964cde4db955537))
* webserver config oauth urls ([6941e05](https://github.com/NASA-IMPACT/veda-data-airflow/commit/6941e0515d458fe14d272e8953ff2b032a1826d2))


### Maintenance & Internal Tasks

* add release-please workflow ([#524](https://github.com/NASA-IMPACT/veda-data-airflow/issues/524)) ([b9289ce](https://github.com/NASA-IMPACT/veda-data-airflow/commit/b9289ce11ea8e3420f0a792724a6952718d3493f))
* adjust dependabot frequency ([#572](https://github.com/NASA-IMPACT/veda-data-airflow/issues/572)) ([9bb9d67](https://github.com/NASA-IMPACT/veda-data-airflow/commit/9bb9d67c3ae51a1f28067165c70952afb8a83cd6))
* remove automate-cog-transformation DAG ([918e86d](https://github.com/NASA-IMPACT/veda-data-airflow/commit/918e86df4e8a517e98d2c84cb8470c9ac0b05b61))
* remove release-please CHANGELOG from pre-commit check ([#553](https://github.com/NASA-IMPACT/veda-data-airflow/issues/553)) ([5d226ee](https://github.com/NASA-IMPACT/veda-data-airflow/commit/5d226eefd4052f2eff9a0e5718dbc0705241564b))
* run pre-commit ([#501](https://github.com/NASA-IMPACT/veda-data-airflow/issues/501)) ([5758057](https://github.com/NASA-IMPACT/veda-data-airflow/commit/5758057dbfdca6c2f7ef889ed37dc826a4aa2789))
* run pre-commit ([#547](https://github.com/NASA-IMPACT/veda-data-airflow/issues/547)) ([4dbd1ea](https://github.com/NASA-IMPACT/veda-data-airflow/commit/4dbd1ea97b8f675ab6b40d7bf7782c194284223c))
* update uv usage ([#500](https://github.com/NASA-IMPACT/veda-data-airflow/issues/500)) ([ee17b74](https://github.com/NASA-IMPACT/veda-data-airflow/commit/ee17b745a887efe55e57c03719c4393d114f91d3))
