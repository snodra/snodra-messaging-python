"""The package README's Python block, kept where the README test finds it and mypy checks it."""

# snippet:observability-usage begin
import snodra
from snodra_observability import Observability


def build(settings: snodra.Settings) -> snodra.App:
    return snodra.App(
        settings,
        telemetry=Observability(),  # uses the global providers; or meter_provider, tracer_provider, propagator
    )


# snippet:observability-usage end
