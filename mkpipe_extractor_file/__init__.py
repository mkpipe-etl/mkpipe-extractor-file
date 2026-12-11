from typing import Optional

from mkpipe.exceptions import ConfigError
from mkpipe.spark.base import BaseExtractor
from mkpipe.models import ConnectionConfig, ExtractResult, TableConfig
from mkpipe.utils import get_logger

JAR_PACKAGES = [
    'org.apache.hadoop:hadoop-aws:3.4.1',
    'software.amazon.awssdk:bundle:2.29.52',
    'com.google.cloud.bigdataoss:gcs-connector:hadoop3-2.2.25',
    'org.apache.iceberg:iceberg-spark-runtime-4.1_2.13:1.11.0',
    'org.apache.iceberg:iceberg-aws-bundle:1.11.0',
    'io.delta:delta-spark_2.13:4.1.0',
]

logger = get_logger(__name__)

SUPPORTED_FORMATS = ('parquet', 'csv', 'json', 'orc', 'avro', 'iceberg', 'delta')
SUPPORTED_CATALOGS = ('glue', 'nessie', 'rest', 'hadoop', 'unity', 'hms')


class FileExtractor(BaseExtractor, variant='file'):
    def __init__(self, connection: ConnectionConfig):
        self.connection = connection
        self.storage = connection.extra.get('storage', 'local')
        self.format = connection.extra.get('format', 'parquet')
        self.base_path = connection.extra.get('path', '')
        self.bucket_name = connection.bucket_name
        self.aws_access_key = connection.aws_access_key
        self.aws_secret_key = connection.aws_secret_key
        self.region = connection.region
        self.credentials_file = connection.credentials_file
        self.catalog = connection.extra.get('catalog', None)
        self.catalog_name = connection.extra.get('catalog_name', 'default')
        self.catalog_database = connection.extra.get('catalog_database', 'default')
        self.catalog_uri = connection.extra.get('catalog_uri', None)
        self.catalog_warehouse = connection.extra.get('catalog_warehouse', None)
        self._tz_columns = set()

        if self.format not in SUPPORTED_FORMATS:
            raise ConfigError(
                f"Unsupported format: '{self.format}'. "
                f"Supported: {SUPPORTED_FORMATS}"
            )
        if self.catalog and self.catalog not in SUPPORTED_CATALOGS:
            raise ConfigError(
                f"Unsupported catalog: '{self.catalog}'. "
                f"Supported: {SUPPORTED_CATALOGS}"
            )

    def _resolve_path(self, table_name: str) -> str:
        if self.base_path:
            return f'{self.base_path.rstrip("/")}/{table_name}'
        if self.storage == 's3' and self.bucket_name:
            prefix = self.connection.s3_prefix or ''
            return f's3a://{self.bucket_name}/{prefix.strip("/")}/{table_name}'
        return table_name

    def _configure_storage(self, spark):
        hadoop = spark.sparkContext._jsc.hadoopConfiguration()
        if self.storage == 's3':
            if self.aws_access_key:
                hadoop.set('fs.s3a.access.key', self.aws_access_key)
                hadoop.set('fs.s3a.secret.key', self.aws_secret_key or '')
            if self.region:
                hadoop.set('fs.s3a.endpoint.region', self.region)
            
            # Set timeout values as milliseconds (not "60s" format)
            hadoop.set('fs.s3a.connection.timeout', '60000')
            hadoop.set('fs.s3a.connection.establish.timeout', '60000')
            hadoop.set('fs.s3a.attempts.maximum', '10')
            hadoop.set('fs.s3a.retry.limit', '5')
        elif self.storage == 'gcs':
            if self.credentials_file:
                hadoop.set('google.cloud.auth.service.account.json.keyfile', self.credentials_file)

    def _configure_delta_catalog(self, spark):
        """Register a Delta catalog (Unity Catalog or Hive Metastore) in the active Spark session."""
        sc = spark.conf
        name = self.catalog_name

        sc.set('spark.sql.extensions',
               'io.delta.sql.DeltaSparkSessionExtension')
        sc.set('spark.sql.catalog.spark_catalog',
               'org.apache.spark.sql.delta.catalog.DeltaCatalog')

        if self.catalog == 'unity':
            sc.set(f'spark.sql.catalog.{name}', 'com.databricks.spark.sql.catalog.UnitySessionCatalog')
            if self.catalog_uri:
                sc.set('spark.databricks.unityCatalog.enabled', 'true')
                sc.set('spark.databricks.unityCatalog.host', self.catalog_uri)
            token = self.connection.extra.get('unity_token', None)
            if token:
                sc.set('spark.databricks.unityCatalog.token', token)

        elif self.catalog == 'hms':
            sc.set(f'spark.sql.catalog.{name}', 'org.apache.spark.sql.delta.catalog.DeltaCatalog')
            if self.catalog_uri:
                sc.set('spark.hadoop.hive.metastore.uris', self.catalog_uri)

    def _configure_catalog(self, spark):
        """Register the Iceberg catalog in the active Spark session."""
        sc = spark.conf
        name = self.catalog_name

        if self.catalog == 'glue':
            sc.set(f'spark.sql.catalog.{name}', 'org.apache.iceberg.spark.SparkCatalog')
            sc.set(f'spark.sql.catalog.{name}.catalog-impl', 'org.apache.iceberg.aws.glue.GlueCatalog')
            sc.set(f'spark.sql.catalog.{name}.io-impl', 'org.apache.iceberg.aws.s3.S3FileIO')
            if self.catalog_warehouse:
                sc.set(f'spark.sql.catalog.{name}.warehouse', self.catalog_warehouse)
            if self.region:
                sc.set(f'spark.sql.catalog.{name}.glue.region', self.region)
                sc.set(f'spark.sql.catalog.{name}.client.region', self.region)
            if self.aws_access_key:
                sc.set(f'spark.sql.catalog.{name}.s3.access-key-id', self.aws_access_key)
                sc.set(f'spark.sql.catalog.{name}.s3.secret-access-key', self.aws_secret_key or '')
            # AWS SDK v2 DefaultCredentialsProvider uses SystemPropertyCredentialsProvider
            # which reads from Java system properties. Set them so Glue client can authenticate.
            jvm = spark.sparkContext._jvm
            sys_props = jvm.java.lang.System
            if self.aws_access_key:
                sys_props.setProperty('aws.accessKeyId', self.aws_access_key)
                sys_props.setProperty('aws.secretAccessKey', self.aws_secret_key or '')
            if self.region:
                sys_props.setProperty('aws.region', self.region)

        elif self.catalog == 'nessie':
            sc.set(f'spark.sql.catalog.{name}', 'org.apache.iceberg.spark.SparkCatalog')
            sc.set(f'spark.sql.catalog.{name}.catalog-impl', 'org.apache.iceberg.nessie.NessieCatalog')
            sc.set(f'spark.sql.catalog.{name}.io-impl', 'org.apache.iceberg.aws.s3.S3FileIO')
            if self.catalog_uri:
                sc.set(f'spark.sql.catalog.{name}.uri', self.catalog_uri)
            if self.catalog_warehouse:
                sc.set(f'spark.sql.catalog.{name}.warehouse', self.catalog_warehouse)
            ref = self.connection.extra.get('nessie_ref', 'main')
            sc.set(f'spark.sql.catalog.{name}.ref', ref)
            auth_type = self.connection.extra.get('nessie_auth_type', 'NONE')
            sc.set(f'spark.sql.catalog.{name}.auth-type', auth_type)
            if auth_type == 'BEARER':
                token = self.connection.extra.get('nessie_token', '')
                sc.set(f'spark.sql.catalog.{name}.auth.token', token)

        elif self.catalog == 'rest':
            sc.set(f'spark.sql.catalog.{name}', 'org.apache.iceberg.spark.SparkCatalog')
            sc.set(f'spark.sql.catalog.{name}.type', 'rest')
            if self.catalog_uri:
                sc.set(f'spark.sql.catalog.{name}.uri', self.catalog_uri)
            if self.catalog_warehouse:
                sc.set(f'spark.sql.catalog.{name}.warehouse', self.catalog_warehouse)
            credential = self.connection.extra.get('rest_credential', None)
            if credential:
                sc.set(f'spark.sql.catalog.{name}.credential', credential)
            token = self.connection.extra.get('rest_token', None)
            if token:
                sc.set(f'spark.sql.catalog.{name}.token', token)
            scope = self.connection.extra.get('rest_scope', None)
            if scope:
                sc.set(f'spark.sql.catalog.{name}.scope', scope)

        elif self.catalog == 'hadoop':
            sc.set(f'spark.sql.catalog.{name}', 'org.apache.iceberg.spark.SparkCatalog')
            sc.set(f'spark.sql.catalog.{name}.type', 'hadoop')
            if self.catalog_warehouse:
                sc.set(f'spark.sql.catalog.{name}.warehouse', self.catalog_warehouse)

        # Note: spark.sql.extensions is a static config and must be set during SparkSession creation
        # Check if extensions are already configured
        try:
            extensions = sc.get('spark.sql.extensions', '')
            if 'IcebergSparkSessionExtensions' not in extensions:
                logger.warning({
                    'message': 'Iceberg extensions not found in spark.sql.extensions',
                    'hint': 'Add to SparkSession config: spark.sql.extensions=org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions'
                })
        except Exception:
            pass

    def _timestamp_columns(self, df, columns) -> set:
        """Iterate columns whose Spark type is a timezone-aware timestamp."""
        types = dict(df.dtypes)
        return {column for column in columns if types.get(column) == 'timestamp'}

    def detect_tz_aware(self, table, spark) -> bool:
        """True only when every iterate column is a Spark timestamp.

        ``iterate_column_type`` is a hint: a CSV/JSON column can be declared
        ``datetime`` while Spark reads it as a string. Treating a string as an
        instant would shift the watermark by the session timezone.
        """
        columns = table.iterate_columns
        if not columns:
            return False
        return len(self._tz_columns & set(columns)) == len(columns)

    def extract(self, table: TableConfig, spark, last_point: Optional[str] = None) -> ExtractResult:
        logger.info({
            'table': table.target_name,
            'status': 'extracting',
            'storage': self.storage,
            'format': self.format,
            'catalog': self.catalog,
        })

        self._configure_storage(spark)
        path = self._resolve_path(table.name)

        if self.format == 'iceberg':
            if self.catalog:
                self._configure_catalog(spark)
            full_table = f'{self.catalog_name}.{self.catalog_database}.{table.name}'
            df = spark.read.format('iceberg').load(full_table)
        elif self.format == 'delta':
            if self.catalog:
                self._configure_delta_catalog(spark)
                df = spark.table(f'{self.catalog_name}.{table.name}')
            else:
                df = spark.read.format('delta').load(path)
        else:
            reader = spark.read.format(self.format)
            if self.format == 'csv':
                reader = reader.option('header', 'true').option('inferSchema', 'true')
            df = reader.load(path)

        if not df.take(1):
            logger.info({'table': table.target_name, 'status': 'empty_source_initial_load'})
            return ExtractResult(df=df, write_mode='overwrite')

        has_static_bounds = table.filter_lower_bound is not None or table.filter_upper_bound is not None
        columns = table.iterate_columns
        self._tz_columns = self._timestamp_columns(df, columns)
        is_multi = table.is_multi_iterate_column
        write_mode = 'overwrite'
        last_point_value = None

        if table.replication_method.value == 'incremental' and table.iterate_column:
            from pyspark.sql import functions as F
            if has_static_bounds:
                if is_multi:
                    or_cond = None
                    for col in columns:
                        col_cond = F.lit(True)
                        if table.filter_lower_bound is not None:
                            col_cond = col_cond & (F.col(col) >= table.filter_lower_bound)
                        if table.filter_upper_bound is not None:
                            col_cond = col_cond & (F.col(col) < table.filter_upper_bound)
                        or_cond = col_cond if or_cond is None else (or_cond | col_cond)
                    df = df.filter(or_cond)
                else:
                    if table.filter_lower_bound is not None:
                        df = df.filter(F.col(columns[0]) >= table.filter_lower_bound)
                    if table.filter_upper_bound is not None:
                        df = df.filter(F.col(columns[0]) < table.filter_upper_bound)
                write_mode = 'append'
                if not df.take(1):
                    logger.info({'table': table.target_name, 'status': 'no_new_data'})
                    return ExtractResult(df=None, write_mode=write_mode)
            elif last_point:
                last_point = self.normalize_watermark(last_point, table, spark)
                if is_multi:
                    or_cond = None
                    for col in columns:
                        cond = F.col(col) >= last_point
                        or_cond = cond if or_cond is None else (or_cond | cond)
                    df = df.filter(or_cond)
                else:
                    df = df.filter(F.col(columns[0]) >= last_point)
                write_mode = 'append'
                if not df.take(1):
                    logger.info({'table': table.target_name, 'status': 'no_new_data'})
                    return ExtractResult(df=None, write_mode=write_mode)
            tz_aware = self.resolve_tz_aware(table, spark)

            def _max(col):
                expr = F.max(F.col(col))
                return F.unix_micros(expr) if tz_aware else expr

            if is_multi:
                max_expr = F.greatest(*[_max(c) for c in columns])
                row = df.select(max_expr.alias('max_val')).first()
                if row and row['max_val'] is not None:
                    last_point_value = self.format_watermark(
                        row['max_val'], table, spark
                    )
            else:
                row = df.agg(_max(columns[0]).alias('max_val')).first()
                if row and row['max_val'] is not None:
                    last_point_value = self.format_watermark(
                        row['max_val'], table, spark
                    )

        logger.info({
            'table': table.target_name,
            'status': 'extracted',
            'write_mode': write_mode,
        })

        return ExtractResult(df=df, write_mode=write_mode, last_point_value=last_point_value)
