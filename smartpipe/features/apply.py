"""`smartpipe-feast-apply` — register Feast objects against the live registry."""

from __future__ import annotations

import click

from smartpipe.config import settings
from smartpipe.features.store import USER, build_feature_store, feature_view, push_source
from smartpipe.logging import configure_logging, get_logger


@click.command()
def main() -> None:
    app = settings()
    configure_logging(app.log_level)
    log = get_logger("smartpipe.features.apply")

    store = build_feature_store(app)
    fv = feature_view(app)
    ps = push_source(app)
    store.apply([USER, ps, fv])
    log.info(
        "feast.applied",
        entities=[USER.name],
        push_sources=[ps.name],
        feature_views=[fv.name],
        online_store="redis",
        registry=str(store.config.registry),
    )


if __name__ == "__main__":
    main()
