"""Train the fraud LightGBM model from offline batch features."""

from __future__ import annotations

import json
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from typing import cast

import click
import lightgbm as lgb
import pandas as pd
from sklearn.metrics import roc_auc_score
from sklearn.model_selection import train_test_split

from smartpipe.config import AppSettings, settings
from smartpipe.logging import configure_logging, get_logger
from smartpipe.model.artifacts import METADATA_FILE_NAME, MODEL_FILE_NAME, put_json, put_text
from smartpipe.schema import LABEL_COLUMN, MODEL_FEATURE_COLUMNS
from smartpipe.streaming.spark import build_spark

LIGHTGBM_OBJECTIVE = "binary"
LIGHTGBM_METRIC = "auc"
LIGHTGBM_VERBOSITY = -1


@dataclass(frozen=True, slots=True)
class TrainingResult:
    model_uri: str
    metadata_uri: str
    auc: float
    training_rows: int
    validation_rows: int
    trained_at: str


def load_training_frame(app: AppSettings) -> pd.DataFrame:
    """Read offline feature parquet through Spark's configured S3A client."""
    required_columns = [*MODEL_FEATURE_COLUMNS, LABEL_COLUMN]
    spark = build_spark(app, app_suffix="model-train")
    try:
        frame = cast(
            pd.DataFrame,
            spark.read.parquet(app.s3.batch_features_uri).select(*required_columns).toPandas(),
        )
    finally:
        spark.stop()
    return frame.dropna(subset=required_columns)


def _validate_training_frame(frame: pd.DataFrame) -> None:
    missing = set(MODEL_FEATURE_COLUMNS).union({LABEL_COLUMN}) - set(frame.columns)
    if missing:
        raise ValueError(f"training data missing required columns: {sorted(missing)}")
    if frame.empty:
        raise ValueError("training data is empty after dropping null feature/label rows")
    labels = frame[LABEL_COLUMN].astype(int)
    if labels.nunique() != 2:
        raise ValueError("training data must contain both fraud and non-fraud labels")


def train_model(app: AppSettings) -> TrainingResult:
    """Train, validate, and persist the configured LightGBM classifier."""
    log = get_logger("smartpipe.model.train")
    frame = load_training_frame(app)
    _validate_training_frame(frame)

    x = frame.loc[:, MODEL_FEATURE_COLUMNS].astype(float)
    y = frame[LABEL_COLUMN].astype(int)
    x_train, x_valid, y_train, y_valid = train_test_split(
        x,
        y,
        test_size=app.model.test_size,
        random_state=app.generator.seed,
        stratify=y,
    )

    model = lgb.LGBMClassifier(
        objective=LIGHTGBM_OBJECTIVE,
        learning_rate=app.model.learning_rate,
        num_leaves=app.model.num_leaves,
        n_estimators=app.model.n_estimators,
        min_data_in_leaf=app.model.min_data_in_leaf,
        feature_fraction=app.model.feature_fraction,
        bagging_fraction=app.model.bagging_fraction,
        random_state=app.generator.seed,
        verbosity=LIGHTGBM_VERBOSITY,
    )
    model.fit(
        x_train,
        y_train,
        eval_set=[(x_valid, y_valid)],
        eval_metric=LIGHTGBM_METRIC,
        callbacks=[lgb.early_stopping(app.model.early_stopping_rounds, verbose=False)],
    )

    probabilities = model.predict_proba(x_valid)[:, 1]
    auc = float(roc_auc_score(y_valid, probabilities))
    if auc < app.model.min_auc:
        raise RuntimeError(
            f"holdout AUC {auc:.4f} is below configured minimum {app.model.min_auc:.4f}"
        )

    booster = model.booster_
    model_uri = put_text(
        app=app,
        file_name=MODEL_FILE_NAME,
        body=booster.model_to_string(),
        content_type="text/plain",
    )
    trained_at = datetime.now(tz=UTC).isoformat()
    metadata = {
        "model_name": app.model.name,
        "model_version": app.model.version,
        "model_uri": model_uri,
        "feature_columns": list(MODEL_FEATURE_COLUMNS),
        "label_column": LABEL_COLUMN,
        "auc": auc,
        "min_auc": app.model.min_auc,
        "score_threshold": app.model.score_threshold,
        "training_rows": len(x_train),
        "validation_rows": len(x_valid),
        "trained_at": trained_at,
    }
    metadata_uri = put_json(app=app, file_name=METADATA_FILE_NAME, payload=metadata)
    result = TrainingResult(
        model_uri=model_uri,
        metadata_uri=metadata_uri,
        auc=auc,
        training_rows=len(x_train),
        validation_rows=len(x_valid),
        trained_at=trained_at,
    )
    log.info("model.trained", **asdict(result))
    return result


@click.command()
def main() -> None:
    app = settings()
    configure_logging(app.log_level)
    result = train_model(app)
    click.echo(json.dumps(asdict(result), indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
