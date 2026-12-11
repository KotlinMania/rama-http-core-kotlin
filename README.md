# rama-http-core-kotlin in Kotlin

[![GitHub link](https://img.shields.io/badge/GitHub-KotlinMania%2Frama--http--core--kotlin-blue.svg)](https://github.com/KotlinMania/rama-http-core-kotlin)
[![Maven Central](https://img.shields.io/maven-central/v/io.github.kotlinmania/rama-http-core-kotlin)](https://central.sonatype.com/artifact/io.github.kotlinmania/rama-http-core-kotlin)
[![Build status](https://img.shields.io/github/actions/workflow/status/KotlinMania/rama-http-core-kotlin/ci.yml?branch=main)](https://github.com/KotlinMania/rama-http-core-kotlin/actions)

This is a Kotlin Multiplatform line-by-line transliteration port of [`plabayo/rama`](https://github.com/plabayo/rama), the `rama-http-core` crate in `rama-http-core/`.

**Original Project:** This port is based on [`plabayo/rama`](https://github.com/plabayo/rama). All design credit and project intent belong to the upstream authors; this repository is a faithful port to Kotlin Multiplatform with no behavioural changes intended.

### Porting status

This is an **in-progress port** at its first step. The Kotlin here is the unedited first pass of `rust-kotlin.kexe` over `rama-http-core` `0.3.0-alpha.4`, whose source is in `tmp/rama-http-core-0.3.0-alpha.4/`. It has not been built or tested. The goal is feature parity with the upstream Rust crate while providing a native Kotlin Multiplatform API. Where a Kotlin file carries a `// port-lint: source <path>` header, it names the upstream Rust file it was translated from, so the AST-distance tool can track provenance.

- Upstream dependencies with no Kotlin port in the workspace yet: `ahash`, `atomic-waker`, `futures-channel`, `httpdate`, `itoa`, `parking_lot`, `pin-project-lite`, `rama-http-types`, `rama-utils`, `slab`, `want`.

---

## Upstream README — `plabayo/rama`

> The text below is reproduced and lightly edited from [`https://github.com/plabayo/rama`](https://github.com/plabayo/rama). It is the upstream project's own description and remains under the upstream authors' authorship; links have been rewritten to absolute upstream URLs so they continue to resolve from this repository.

[![rama banner](https://raw.githubusercontent.com/plabayo/rama/HEAD/rama-http-core/docs/img/rama_banner.jpeg)](https://ramaproxy.org/)

[![Crates.io][crates-badge]][crates-url]
[![Docs.rs][docs-badge]][docs-url]
[![MIT License][license-mit-badge]][license-mit-url]
[![Apache 2.0 License][license-apache-badge]][license-apache-url]
[![rust version][rust-version-badge]][rust-version-url]
[![Build Status][actions-badge]][actions-url]

[![Discord][discord-badge]][discord-url]
[![Buy Me A Coffee][bmac-badge]][bmac-url]
[![GitHub Sponsors][ghs-badge]][ghs-url]
[![Paypal Donation][paypal-badge]][paypal-url]

[crates-badge]: https://img.shields.io/crates/v/rama-http-core-core.svg
[crates-url]: https://crates.io/crates/rama-http-core
[docs-badge]: https://img.shields.io/docsrs/rama-http-core/latest
[docs-url]: https://docs.rs/rama-http-core/latest/rama_http_core/index.html
[license-mit-badge]: https://img.shields.io/badge/license-MIT-blue.svg
[license-mit-url]: https://github.com/plabayo/rama/blob/main/LICENSE-MIT
[license-apache-badge]: https://img.shields.io/badge/license-APACHE-blue.svg
[license-apache-url]: https://github.com/plabayo/rama/blob/main/LICENSE-APACHE
[rust-version-badge]: https://img.shields.io/badge/rustc-1.91+-blue?style=flat-square&logo=rust
[rust-version-url]: https://www.rust-lang.org
[actions-badge]: https://github.com/plabayo/rama/actions/workflows/CI.yml/badge.svg?branch=main
[actions-url]: https://github.com/plabayo/rama/actions/workflows/CI.yml

[discord-badge]: https://img.shields.io/badge/Discord-%235865F2.svg?style=for-the-badge&logo=discord&logoColor=white
[discord-url]: https://discord.gg/29EetaSYCD
[bmac-badge]: https://img.shields.io/badge/Buy%20Me%20a%20Coffee-ffdd00?style=for-the-badge&logo=buy-me-a-coffee&logoColor=black
[bmac-url]: https://www.buymeacoffee.com/plabayo
[ghs-badge]: https://img.shields.io/badge/sponsor-30363D?style=for-the-badge&logo=GitHub-Sponsors&logoColor=#EA4AAA
[ghs-url]: https://github.com/sponsors/plabayo
[paypal-badge]: https://img.shields.io/badge/paypal-contribution?style=for-the-badge&color=blue
[paypal-url]: https://www.paypal.com/donate/?hosted_button_id=P3KCGT2ACBVFE

🦙 rama® (ラマ) is a modular service framework for the 🦀 Rust language to move and transform your network packets.
The reasons behind the creation of rama can be read in [the "Why Rama" chapter](https://ramaproxy.org/book/why_rama).

## rama-http-core

Rama http protocol implementation and low level utilities.

Forked from [`hyper`] and [`hyper-util`] with the goals of contributing
upstream where we can. Rama's requirements do not however match 1-on-1
with [`hyper`] given we want the ability to be able to deviate from RFC's
where is required and also expose more low level control than is required
for most other http purposes.

This crate is used by [`rama-http-backend`] and thus also [`rama`].

Crate used by the end-user [`rama`] crate and `rama` "http" crate authors alike.

Learn more about [`rama`]:

- Github: <https://github.com/plabayo/rama>
- Book: <https://ramaproxy.org/book/>

[`hyper`]: https://github.com/hyperium/hyper
[`hyper-util`]: https://github.com/hyperium/hyper-util
[`rama`]: https://github.com/plabayo/rama
[`rama-http-backend`]: https://github.com/plabayo/rama/tree/main/rama-http-backend

---

## About this Kotlin port

### Installation

Not yet published to Maven Central. Once it is, the coordinates are:

```kotlin
dependencies {
    implementation("io.github.kotlinmania:rama-http-core-kotlin:0.1.1")
}
```

The Kotlin package is `io.github.kotlinmania.ramahttpcore`.

### Building

```bash
./gradlew build
./gradlew test
```

The build uses Kotlin `2.4.21` (`versions.kotlin` in `gradle.properties`). This port has not been built yet.

### Targets

The build configures the workspace's 17 targets:

- `jvm`
- `android`
- `js`
- `wasmJs`
- `wasmWasi`
- `macosArm64`
- `linuxX64`
- `linuxArm64`
- `mingwX64`
- `androidNativeArm64`
- `androidNativeX64`
- `iosArm64`
- `iosSimulatorArm64`
- `tvosArm64`
- `tvosSimulatorArm64`
- `watchosDeviceArm64`
- `watchosSimulatorArm64`

### Porting guidelines

See [AGENTS.md](AGENTS.md) for translator discipline, port-lint header convention, and Rust → Kotlin idiom mapping.

### License

This Kotlin port is distributed under the same `MIT OR Apache-2.0` terms as the upstream [`plabayo/rama`](https://github.com/plabayo/rama). See [LICENSE-APACHE](LICENSE-APACHE) and [LICENSE-MIT](LICENSE-MIT) (and [NOTICE](NOTICE)) for the full text.

Original work copyrighted by the rama-http-core authors.  
Kotlin port: Copyright (c) 2026 Sydney Renee and The Solace Project.

### Acknowledgments

Thanks to the [`plabayo/rama`](https://github.com/plabayo/rama) maintainers and contributors for the original Rust implementation. This port reproduces their work in Kotlin Multiplatform; bug reports about upstream design or behavior should go to the upstream repository.
