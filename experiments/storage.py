"""Path size and deletion helpers that work on ADLS and the local filesystem."""

from __future__ import annotations

from pathlib import Path


def _uri(path: str) -> str:
    if "://" in path:
        return path.replace("\\", "/")
    return Path(path).resolve().as_uri()


def _hadoop_path(spark, path: str):
    return spark._jvm.org.apache.hadoop.fs.Path(_uri(path))


def _hadoop_conf(spark):
    """Hadoop config that includes session settings such as a storage key set with spark.conf.set."""
    try:
        return spark._jsparkSession.sessionState().newHadoopConf()
    except Exception:
        return spark._jsc.hadoopConfiguration()


def _filesystem(spark, path: str):
    uri = spark._jvm.java.net.URI(_uri(path))
    return spark._jvm.org.apache.hadoop.fs.FileSystem.get(uri, _hadoop_conf(spark))


def path_size_bytes(spark, path: str) -> int:
    summary = _filesystem(spark, path).getContentSummary(_hadoop_path(spark, path))
    return int(summary.getLength())


def list_files(spark, path: str, suffix: str = ".parquet") -> list[str]:
    """Every file under path (recursively) whose name ends with suffix, sorted."""
    iterator = _filesystem(spark, path).listFiles(_hadoop_path(spark, path), True)
    found = []
    while iterator.hasNext():
        file_path = iterator.next().getPath().toString()
        if file_path.endswith(suffix):
            found.append(file_path)
    return sorted(found)


def delete_path(spark, path: str) -> None:
    _filesystem(spark, path).delete(_hadoop_path(spark, path), True)


def write_text(spark, path: str, text: str) -> None:
    stream = _filesystem(spark, path).create(_hadoop_path(spark, path), True)
    writer = spark._jvm.java.io.OutputStreamWriter(stream, "UTF-8")
    writer.write(text)
    writer.close()


def read_manifest(spark, subset_path: str) -> dict:
    manifest_path = f"{subset_path.rstrip('/')}/manifest.json"
    row = spark.read.option("multiLine", True).json(manifest_path).first()
    if row is None:
        return {}
    return row.asDict(recursive=True)
