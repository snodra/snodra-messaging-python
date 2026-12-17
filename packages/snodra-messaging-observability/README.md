<p align="center">
  <img alt="Snodra Messaging for Python mascot" src="https://raw.githubusercontent.com/snodra/snodra-messaging-python/main/docs/assets/brand/svg/snodra-messaging.svg" width="120">
</p>

<h1 align="center">snodra-messaging-observability</h1>

<p align="center">
  OpenTelemetry metrics and tracing for the Snodra messaging suite.
</p>

<p align="center">
  <a href="https://pypi.org/project/snodra-messaging-observability/"><img alt="PyPI" src="https://img.shields.io/pypi/v/snodra-messaging-observability"></a>
  <a href="https://snodra.damoreira.com/docs/messaging/python/api/#telemetry"><img alt="docs" src="https://img.shields.io/badge/docs-snodra.damoreira.com-0B5FFF"></a>
  <a href="https://github.com/snodra/snodra-messaging-python/blob/main/LICENSE"><img alt="license" src="https://img.shields.io/badge/license-Apache--2.0-blue"></a>
</p>

---

## What it is

`snodra_observability.Observability`, the core's `snodra.Telemetry` interface on the OpenTelemetry API. The core
defaults to `snodra.NoTelemetry()` and never imports OpenTelemetry; this package is where it lives.

## Install

```sh
pip install 'snodra-messaging-observability~=0.22.2'
```

It needs Python 3.12 or later and depends on `snodra-messaging` of the same version and `opentelemetry-api`.

## Usage

```python
import snodra
from snodra_observability import Observability


def build(settings: snodra.Settings) -> snodra.App:
    return snodra.App(
        settings,
        telemetry=Observability(),  # uses the global providers; or meter_provider, tracer_provider, propagator
    )
```

One `Observability` serves one `App`. Every instrument is created on the meter of scope `snodra`: the hub client's
calls, connections and credentials; every outbox send attempt and the outbox's backlog; each consumed record's final
outcome per processor and its handlers' time; each processor's state, lag per segment and dead letters; the sagas, their
deadlines and command failures; and each idempotent external call's outcome. Every label comes from a bounded set.

The gauges are observed at each collection from what the app last sampled in memory, so an export never touches a
store. The instruments, their kinds and labels are listed on the
[API page](https://snodra.damoreira.com/docs/messaging/python/api/#telemetry).

## Documentation

<https://snodra.damoreira.com/docs/messaging/python/api/#telemetry>, and the library's pages:
<https://snodra.damoreira.com/docs/messaging/python/>.

## Contributing

Branches off `main`, conventional commits, a pull request with a green workflow.

## Releases

Released with every package of the repository, under one version: [Releases](https://github.com/snodra/snodra-messaging-python#releases).

## License

[Apache-2.0](https://github.com/snodra/snodra-messaging-python/blob/main/LICENSE) © 2026 Guilherme D'Amoreira.
