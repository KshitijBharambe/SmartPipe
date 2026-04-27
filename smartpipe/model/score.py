"""Online fraud scoring against the latest Redis feature vector."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass

import click
import lightgbm as lgb
import pandas as pd

from smartpipe.config import AppSettings, settings
from smartpipe.features.online import feature_timestamp, fetch_online_features
from smartpipe.logging import configure_logging, get_logger
from smartpipe.model.artifacts import METADATA_FILE_NAME, MODEL_FILE_NAME, get_json, get_text
from smartpipe.schema import MODEL_FEATURE_COLUMNS


@dataclass(frozen=True, slots=True)
class ScoreResult:
    user_id: str
    probability: float
    is_fraud: bool
    threshold: float
    feature_ts: str | None
    model_uri: str | None


def score_user(app: AppSettings, user_id: str) -> ScoreResult:
    metadata = get_json(app, METADATA_FILE_NAME)
    feature_columns = tuple(metadata.get("feature_columns") or MODEL_FEATURE_COLUMNS)
    features = fetch_online_features(app, user_id)
    missing = set(feature_columns) - set(features)
    if missing:
        raise KeyError(f"online feature vector missing columns: {sorted(missing)}")

    model = lgb.Booster(model_str=get_text(app, MODEL_FILE_NAME))
    vector = pd.DataFrame([{name: features[name] for name in feature_columns}]).astype(float)
    probability = float(model.predict(vector)[0])
    result = ScoreResult(
        user_id=user_id,
        probability=probability,
        is_fraud=probability >= app.model.score_threshold,
        threshold=app.model.score_threshold,
        feature_ts=feature_timestamp(features),
        model_uri=metadata.get("model_uri") if isinstance(metadata.get("model_uri"), str) else None,
    )
    get_logger("smartpipe.model.score").info("model.scored", **asdict(result))
    return result


@click.command()
@click.option("--user-id", required=True, help="user entity id to score")
def main(user_id: str) -> None:
    app = settings()
    configure_logging(app.log_level)
    result = score_user(app=app, user_id=user_id)
    click.echo(json.dumps(asdict(result), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
