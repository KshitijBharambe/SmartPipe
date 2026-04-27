"""SparkSession factory shared by streaming and batch jobs."""

from __future__ import annotations

import os
import shutil
import subprocess
from pathlib import Path

from pyspark.sql import SparkSession

from smartpipe.config import AppSettings

# Spark 4.0 officially supports Java 17 and 21 (both LTS). Java 22 still has
# the legacy `jdk.internal.ref.Cleaner` and works in practice for the dev
# stack, so we accept it with the LTS releases. Java 24+ removed the class
# and is rejected.
SPARK_SUPPORTED_JAVA_MAJOR: tuple[int, ...] = (17, 21, 22)


def _ensure_compatible_java_home() -> None:
    """Spark 4 requires Java 17 or 21. On macOS, fall back to `java_home`.

    If `JAVA_HOME` is unset or points to an unsupported runtime, look for a
    supported JDK via `/usr/libexec/java_home` (macOS) or `JAVA_HOME_<N>` env
    vars and set `JAVA_HOME` for the spawned JVM. Raises if nothing matches.
    """
    if _java_home_supported(os.environ.get("JAVA_HOME")):
        return

    for candidate in _candidate_java_homes():
        if _java_home_supported(candidate):
            os.environ["JAVA_HOME"] = candidate
            os.environ["PATH"] = f"{candidate}/bin:{os.environ.get('PATH', '')}"
            return

    raise RuntimeError(
        "Spark 4.x requires Java 17 or 21 on the driver. None of the candidate "
        "JDKs are usable. Install Temurin 21 (or set JAVA_HOME to a supported "
        "JDK) and re-run."
    )


def _java_home_supported(java_home: str | None) -> bool:
    if not java_home:
        return False
    java_bin = Path(java_home) / "bin" / "java"
    if not java_bin.is_file():
        return False
    try:
        result = subprocess.run(
            [str(java_bin), "-version"],
            check=True,
            capture_output=True,
            text=True,
        )
    except (subprocess.SubprocessError, OSError):
        return False
    output = result.stderr or result.stdout
    for line in output.splitlines():
        if "version" in line:
            try:
                major = int(line.split('"')[1].split(".")[0])
            except (IndexError, ValueError):
                continue
            return major in SPARK_SUPPORTED_JAVA_MAJOR
    return False


def _candidate_java_homes() -> list[str]:
    candidates: list[str] = []
    for major in SPARK_SUPPORTED_JAVA_MAJOR:
        env_var = f"JAVA_HOME_{major}"
        value = os.environ.get(env_var)
        if value:
            candidates.append(value)
    macos_helper = "/usr/libexec/java_home"
    if shutil.which(macos_helper) or Path(macos_helper).is_file():
        for major in SPARK_SUPPORTED_JAVA_MAJOR:
            try:
                result = subprocess.run(
                    [macos_helper, "-v", str(major)],
                    check=True,
                    capture_output=True,
                    text=True,
                )
                value = result.stdout.strip()
                if value:
                    candidates.append(value)
            except subprocess.CalledProcessError:
                continue
    for jdk_dir in ("/Library/Java/JavaVirtualMachines", "/usr/lib/jvm"):
        root = Path(jdk_dir)
        if not root.is_dir():
            continue
        for entry in root.iterdir():
            macos_home = entry / "Contents" / "Home"
            if macos_home.is_dir():
                candidates.append(str(macos_home))
            if (entry / "bin" / "java").is_file():
                candidates.append(str(entry))
    return candidates


def build_spark(app: AppSettings, app_suffix: str) -> SparkSession:
    """Build a SparkSession configured for Kafka + S3A access.

    `app_suffix` distinguishes concurrent jobs in Spark UI metrics.
    """
    _ensure_compatible_java_home()
    builder = (
        SparkSession.builder.appName(f"{app.spark_app_name}-{app_suffix}")
        .master(app.spark_master)
        .config("spark.jars.packages", app.spark_packages)
        .config("spark.driver.memory", app.spark_driver_memory)
        .config("spark.executor.memory", app.spark_executor_memory)
        .config("spark.sql.shuffle.partitions", str(app.spark_shuffle_partitions))
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer")
        .config("spark.sql.adaptive.enabled", "true")
        # Spark 4.1.1 has a known NPE in
        # ProgressContext#extractSourceProgress when streaming metrics are
        # enabled with foreachBatch. Disable until fix lands upstream.
        .config("spark.sql.streaming.metricsEnabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
        .config("spark.hadoop.fs.s3a.endpoint", app.s3.endpoint_url)
        .config("spark.hadoop.fs.s3a.path.style.access", "true")
        .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
        .config(
            "spark.hadoop.fs.s3a.aws.credentials.provider",
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider",
        )
        .config("spark.hadoop.fs.s3a.access.key", app.s3.access_key)
        .config("spark.hadoop.fs.s3a.secret.key", app.s3.secret_key)
        .config("spark.hadoop.fs.s3a.region", app.s3.region)
    )
    spark = builder.getOrCreate()
    spark.sparkContext.setLogLevel("WARN")
    return spark
