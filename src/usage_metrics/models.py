"""Pandera schemas for usage_metrics Parquet outputs.

Each table is defined once, as a :class:`pandera.pyarrow.DataFrameSchema`. This is the
source of truth for the table's column types, which columns may be null, its primary
key, and its documentation. The pyarrow schema and pandas dtypes used to write Parquet
files are derived from it by :mod:`usage_metrics.schemas`, and the asset checks in
:mod:`usage_metrics.checks` validate the written data with it directly.

Column descriptions and the table description are written into the Parquet file footer
under the key ``description``, so they travel with the data. The table description can
be read back with ``pyarrow.parquet.read_schema(path).metadata`` and a column's with
``pyarrow.parquet.read_schema(path).field(name).metadata``. Only pyarrow can read the
column descriptions: other readers see them as part of an opaque ``ARROW:schema`` entry.

Pandera doesn't parse python's datetime.datetime so we need to use the native
:class:`pandera.dtypes.Timestamp`. Pandera also doesn't keep a timestamp's unit or time
zone, so timestamps are written to Parquet as naive microseconds.
"""

import collections
import copy
from typing import cast

import pandera.pyarrow as pandera
from pandera.dtypes import Timestamp

PARTITION_KEY_DESCRIPTION = (
    "The Dagster daily partition (YYYY-MM-DD) of the ETL run that produced this row. "
    "Set when the Parquet file is written, so a single partition can be selected "
    "when reading."
)
VERSION_DESCRIPTION = "The version of the PUDL database (e.g., stable, nightly, 2026.1) accessed by a user."

ANONYMOUS_USER_ID_DESCRIPTION = (
    "The unique ID of the logged-in user. Null for anonymous visitors. Implemented "
    "09-2025."
)
LOGGED_IN_USER_ID_DESCRIPTION = (
    "The unique ID of the logged-in user. Always set, because only logged-in users "
    "can do this."
)
LOGGED_IN_USER_DOMAIN_DESCRIPTION = (
    "User's email domain - the part of a user's email address that follows the '@' "
    "symbol."
)


def _column(
    name: str,
    dtype: type,
    description: str,
    pattern: str | None = None,
    nullable: bool = True,
) -> pandera.Column:
    """Build a pandera Column with a description and optional pattern.

    Columns are nullable unless ``nullable=False`` or they are part of a primary key;
    see :func:`_table_schema`.

    Args:
        name: The column name.
        dtype: The column type.
        description: The column description.
        pattern: A regular expression that every non-null value must match in full.
        nullable: Whether the column may contain nulls.
    """
    checks = None
    if pattern is not None:
        # str_matches only anchors the start of the value, and doesn't group a
        # pattern's top-level alternatives, so anchor and group them here.
        checks = pandera.Check.str_matches(f"^(?:{pattern})$")
    return pandera.Column(
        dtype, name=name, nullable=nullable, description=description, checks=checks
    )


def _table_schema(
    name: str,
    columns: list[pandera.Column],
    description: str,
    primary_key: list[str] | None = None,
) -> pandera.DataFrameSchema:
    """Build a pandera DataFrameSchema with a table description and primary key.

    The primary key columns must be non-null, and their values unique together.

    Raises:
        ValueError: if a column has no name or its name is repeated, or a primary key
            column isn't one of the columns.
    """
    names = [column.name for column in columns if column.name is not None]
    if len(names) != len(columns):
        raise ValueError(f"Table {name!r} has columns without a name.")
    counts = collections.Counter(names)
    if repeated := sorted(column for column, count in counts.items() if count > 1):
        raise ValueError(f"Table {name!r} repeats column names: {repeated}.")
    table_columns = {n: copy.deepcopy(c) for n, c in zip(names, columns, strict=True)}
    primary_key = primary_key or []
    if missing := [key for key in primary_key if key not in table_columns]:
        raise ValueError(
            f"Table {name!r} has primary key columns {missing} that are not columns."
        )
    for col in primary_key:
        table_columns[col].nullable = False
    return pandera.DataFrameSchema(
        table_columns,
        name=name,
        unique=primary_key or None,
        strict=False,
        description=description,
    )


# S3 access logs are headerless, so raw columns are named by position. The columns with a
# pattern have distinctive formats, so values that don't match are a sign that AWS has
# added or moved a field and the columns are misaligned. The numeric columns are left
# out: they all look alike.
# Metadata derived from:
# https://docs.aws.amazon.com/AmazonS3/latest/userguide/LogFormat.html#log-record-fields
# https://ipinfo.io/developers/lite-api
core_s3_logs = _table_schema(
    name="core_s3_logs",
    columns=[
        _column(name="id", dtype=str, description="A unique ID for each log."),
        _column(
            name="time",
            dtype=Timestamp,
            description="The time at which the request was received; these dates and times are in Coordinated Universal Time (UTC).",
        ),
        _column(
            name="request_uri",
            dtype=str,
            description="The Request-URI part of the HTTP request message.",
            pattern=r"-|[A-Z]+ .*",
        ),
        _column(
            name="operation",
            dtype=str,
            description="The operation listed here is declared as SOAP.operation, REST.HTTP_method.resource_type, WEBSITE.HTTP_method.resource_type, or BATCH.DELETE.OBJECT, or S3.action.resource_type for S3 Lifecycle and logging. For Compute checksum job requests, the operation is listed as S3.COMPUTE.OBJECT.CHECKSUM.",
            pattern=r"[A-Z0-9_]+(\.[A-Za-z0-9_]+)+",
        ),
        _column(
            name="bucket",
            dtype=str,
            description="The name of the bucket that the request was processed against. If the system receives a malformed request and cannot determine the bucket, the request will not appear in any server access log.",
        ),
        _column(
            name="bucket_owner",
            dtype=str,
            description="The canonical user ID of the owner of the source bucket. The canonical user ID is another form of the AWS account ID.",
            pattern=r"[0-9a-f]{64}",
        ),
        _column(
            name="requester",
            dtype=str,
            description="The canonical user ID of the requester, or null for unauthenticated requests. If the requester was an IAM user, this field returns the requester's IAM user name along with the AWS account that the IAM user belongs to. This identifier is the same one used for access control purposes.",
        ),
        _column(
            name="http_status",
            dtype=int,
            description="The numeric HTTP status code of the response.",
        ),
        _column(
            name="megabytes_sent",
            dtype=float,
            description="The total size of the object in question in megabytes.",
        ),
        _column(
            name="normalized_file_downloads",
            dtype=float,
            description="The proportion of the file that is downloaded (0 to 1).",
        ),
        # IP location
        _column(
            name="remote_ip",
            dtype=str,
            description="The apparent IP address of the requester. Intermediate proxies and firewalls might obscure the actual IP address of the machine that's making the request.",
            pattern=r"-|(\d{1,3}\.){3}\d{1,3}|[0-9a-fA-F:]+:[0-9a-fA-F:]*",
        ),
        _column(
            name="remote_ip_org",
            dtype=str,
            description="IP Organization name, as determined by IPInfo.",
        ),
        _column(
            name="remote_ip_country_name",
            dtype=str,
            description="Country where the IP is located, as determined by IPInfo.",
        ),
        _column(
            name="remote_ip_asn",
            dtype=str,
            description="Autonomous System Number as determined by IPInfo.",
        ),
        _column(
            name="remote_ip_bogon",
            dtype=bool,
            description="Is the IP address a bogon (bogus or invalid)?",
        ),
        _column(
            name="remote_ip_country",
            dtype=str,
            description="ISO 3166 country code of the IP address, as determined by IPInfo.",
        ),
        # Other reported context
        _column(
            name="access_point_arn",
            dtype=str,
            description="The Amazon Resource Name (ARN) of the access point of the request. If the access point ARN is malformed or not used, the field will be null",
        ),
        _column(
            name="acl_required",
            dtype=str,
            description="A string that indicates whether the request required an access control list (ACL) for authorization. If the request required an ACL for authorization, the string is Yes. If no ACLs were required, the string is -.",
        ),
        _column(
            name="authentication_type",
            dtype=str,
            description="The type of request authentication used: AuthHeader for authentication headers, QueryString for query string (presigned URL), or a - for unauthenticated requests.",
        ),
        _column(
            name="cipher_suite",
            dtype=str,
            description="The Transport Layer Security (TLS) cipher that was negotiated for an HTTPS request or a - for HTTP.",
        ),
        _column(
            name="error_code",
            dtype=str,
            description="The Amazon S3 Error responses of the GET portion of the copy operation, or - if no error occurred.",
        ),
        _column(
            name="host_header",
            dtype=str,
            description="The endpoint that was used to connect to Amazon S3.",
        ),
        _column(
            name="host_id",
            dtype=str,
            description="The x-amz-id-2 or Amazon S3 extended request ID.",
        ),
        _column(
            name="key",
            dtype=str,
            description="The key (object name) of the object being copied, or - if the operation doesn't take a key parameter.",
        ),
        _column(
            name="object_size",
            dtype=float,
            description="The total size of the object in question in bytes.",
        ),
        _column(
            name="request_id",
            dtype=str,
            description="A string generated by Amazon S3 to uniquely identify each request. For Compute checksum job requests, the Request ID field displays the associated job ID.",
        ),
        _column(
            name="referer",
            dtype=str,
            description="The value of the HTTP Referer header, if present. HTTP user-agents (for example, browsers) typically set this header to the URL of the linking or embedding page when making a request.",
        ),
        _column(
            name="signature_version",
            dtype=str,
            description="The signature version, SigV2 or SigV4, that was used to authenticate the request, or a - for unauthenticated requests.",
            pattern=r"-|SigV[24]",
        ),
        _column(
            name="tls_version",
            dtype=str,
            description="The Transport Layer Security (TLS) version negotiated by the client. The value is one of following: TLSv1.1, TLSv1.2, TLSv1.3, or - if TLS wasn't used.",
            # AWS also logs INVALID_RELAY_TLS_VERSION, which its documentation doesn't list.
            pattern=r"-|TLSv1\.[0-3]|INVALID_RELAY_TLS_VERSION",
        ),
        _column(
            name="total_time",
            dtype=int,
            description="The number of milliseconds that the request was in flight from the server's perspective. This value is measured from the time that your request is received to the time that the last byte of the response is sent. Measurements made from the client's perspective might be longer because of network latency.",
        ),
        _column(
            name="turn_around_time",
            dtype=float,
            description="The number of milliseconds that Amazon S3 spent processing your request. This value is measured from the time that the last byte of your request was received until the time that the first byte of the response was sent.",
        ),
        _column(
            name="user_agent",
            dtype=str,
            description="The value of the HTTP User-Agent header.",
        ),
        _column(
            name="version_id",
            dtype=str,
            description="The version ID in the request, or - if the operation doesn't take a versionId parameter.",
        ),
        _column(name="partition_key", dtype=str, description=PARTITION_KEY_DESCRIPTION),
    ],
    description="Cleaned per-request S3 access logs for PUDL's data distribution bucket.",
    primary_key=["id"],
)


out_s3_daily_summary_by_table = _table_schema(
    name="out_s3_daily_summary_by_table",
    columns=[
        _column(name="id", dtype=str, description="A unique ID for each log."),
        _column(
            name="time",
            dtype=Timestamp,
            description="The day for which metrics are reported.",
        ),
        _column(
            name="table",
            dtype=str,
            description="The PUDL data table accessed by a user.",
        ),
        _column(
            name="version",
            dtype=str,
            description=VERSION_DESCRIPTION,
        ),
        _column(
            name="usage_type",
            dtype=str,
            description="The type of usage activity. Distinguishes between requests made through DuckDB via the eel hole (eel_hole_duckdb), by clicking the download Parquet button in the eel hole (eel_hole_link), by clicking a download link from the docs, or other direct S3 activity.",
        ),
        _column(
            name="megabytes_sent",
            dtype=float,
            description="The total size of the object in question in megabytes.",
        ),
        _column(
            name="normalized_file_downloads",
            dtype=float,
            description="The proportion of the file that is downloaded (0 to 1).",
        ),
        _column(
            name="request_count",
            dtype=int,
            description="The number of requests made per table, usage method and day.",
        ),
        _column(name="partition_key", dtype=str, description=PARTITION_KEY_DESCRIPTION),
    ],
    description="Daily S3 usage totals, aggregated by table and download/usage method.",
    primary_key=["id"],
)

out_s3_daily_summary_by_user = _table_schema(
    name="out_s3_daily_summary_by_user",
    columns=[
        _column(name="id", dtype=str, description="A unique ID for each log."),
        _column(
            name="time",
            dtype=Timestamp,
            description="The day for which metrics are reported.",
        ),
        _column(
            name="table",
            dtype=str,
            description="The PUDL data table accessed by a user.",
        ),
        _column(
            name="version",
            dtype=str,
            description=VERSION_DESCRIPTION,
        ),
        _column(
            name="usage_type",
            dtype=str,
            description="The type of usage activity. Distinguishes between requests made through DuckDB via the eel hole (eel_hole_duckdb), by clicking the download Parquet button in the eel hole (eel_hole_link), by clicking a download link from the docs, or other direct S3 activity.",
        ),
        # IP location
        _column(
            name="remote_ip",
            dtype=str,
            description="The apparent IP address of the requester. Intermediate proxies and firewalls might obscure the actual IP address of the machine that's making the request.",
        ),
        _column(
            name="remote_ip_org",
            dtype=str,
            description="IP Organization name, as determined by IPInfo.",
        ),
        _column(
            name="remote_ip_country_name",
            dtype=str,
            description="Country where the IP is located, as determined by IPInfo.",
        ),
        _column(
            name="megabytes_sent",
            dtype=float,
            description="The total size of the object in question in megabytes.",
        ),
        _column(
            name="normalized_file_downloads",
            dtype=float,
            description="The proportion of the file that is downloaded (0 to 1).",
        ),
        _column(
            name="request_count",
            dtype=int,
            description="The number of requests made per table, usage method and day.",
        ),
        _column(name="partition_key", dtype=str, description=PARTITION_KEY_DESCRIPTION),
    ],
    description="Daily S3 usage totals, aggregated by requester IP and download/usage method.",
    primary_key=["id"],
)

out_s3_daily_summary_by_db = _table_schema(
    name="out_s3_daily_summary_by_db",
    columns=[
        _column(name="id", dtype=str, description="A unique ID for each log."),
        _column(
            name="time",
            dtype=Timestamp,
            description="The day for which metrics are reported.",
        ),
        _column(
            name="database",
            dtype=str,
            description="Which type of database the record is accessing (e.g., pudl.sqlite, ferc1.duckdb). Parquet files are lumped into one parquet_file record.",
        ),
        _column(name="version", dtype=str, description=VERSION_DESCRIPTION),
        _column(
            name="usage_type",
            dtype=str,
            description="The type of usage activity. Distinguishes between requests made through DuckDB via the eel hole (eel_hole_duckdb), by clicking the download Parquet button in the eel hole (eel_hole_link), by clicking a download link from the docs, or other direct S3 activity.",
        ),
        _column(
            name="megabytes_sent",
            dtype=float,
            description="The total size of the object in question in megabytes.",
        ),
        _column(
            name="normalized_file_downloads",
            dtype=float,
            description="The proportion of the file that is downloaded (0 to 1).",
        ),
        _column(
            name="request_count",
            dtype=int,
            description="The number of requests made per table, usage method and day.",
        ),
        _column(name="partition_key", dtype=str, description=PARTITION_KEY_DESCRIPTION),
    ],
    description=(
        "Daily S3 usage totals, aggregated by database (e.g. pudl.sqlite, "
        "ferc1.duckdb) and download/usage method."
    ),
    primary_key=["id"],
)

core_kaggle_logs = _table_schema(
    name="core_kaggle_logs",
    columns=[
        _column(
            name="metrics_date",
            dtype=Timestamp,
            description="The unique date for each metrics snapshot.",
        ),
        # Metrics on Kaggle usage
        _column(
            name="total_views",
            dtype=int,
            description="How many people have viewed this dataset all-time.",
        ),
        _column(
            name="total_downloads",
            dtype=int,
            description="How many people have downloaded this dataset all-time.",
        ),
        _column(
            name="total_votes",
            dtype=int,
            description="How many people have upvoted this dataset all-time.",
        ),
        _column(
            name="usability_rating",
            dtype=float,
            description="The current Kaggle usability rating (out of 10).",
        ),
        # Metadata on dataset
        _column(
            name="dataset_name",
            dtype=str,
            description="The short-hand name (slug) of the dataset.",
        ),
        _column(name="owner", dtype=str, description="The owner of the dataset."),
        _column(name="title", dtype=str, description="The full title of the dataset."),
        _column(
            name="subtitle",
            dtype=str,
            description="The subtitle of the dataset.",
        ),
        _column(
            name="description",
            dtype=str,
            description="The description of the dataset.",
        ),
        _column(
            name="keywords",
            dtype=str,
            description="All keywords associated with the dataset.",
        ),
        _column(
            name="expected_update_frequency",
            dtype=str,
            description="How often the dataset is expected to be updated, as declared in its Kaggle metadata (e.g. 'not specified'). Only reported in newer data.",
        ),
        _column(
            name="dataset_id",
            dtype=str,
            description="The unique dataset ID generated by Kaggle.",
        ),
        _column(
            name="is_private",
            dtype=str,
            description="Whether the dataset is private (not viewable by the public).",
        ),
        _column(
            name="licenses",
            dtype=str,
            description="A list of licenses attributed to the dataset. This is a list of dictionaries that has been dumped into a string during processing.",
        ),
        _column(
            name="collaborators",
            dtype=str,
            description="A list of Kaggle users who are listed as collaborators on this dataset. This is a list of dictionaries that has been dumped into a string during processing.",
        ),
        _column(
            name="data",
            dtype=str,
            description="The Kaggle API's data field for the dataset, dumped into a string during processing as it has no analytical value. It is null because rather than storing data on Kaggle we reference the nightly build outputs in S3.",
        ),
        _column(name="partition_key", dtype=str, description=PARTITION_KEY_DESCRIPTION),
    ],
    description="Daily snapshot of PUDL's Kaggle dataset usage and metadata.",
    primary_key=["metrics_date"],
)

# See: https://docs.github.com/en/rest/metrics/traffic?apiVersion=2022-11-28#get-top-referral-sources
core_github_popular_referrers = _table_schema(
    name="core_github_popular_referrers",
    columns=[
        _column(
            name="metrics_date",
            dtype=Timestamp,
            description="The date for each metrics snapshot.",
        ),
        _column(name="referrer", dtype=str, description="The unique referrer."),
        _column(
            name="total_referrals",
            dtype=int,
            description="Total number of referrals over the last 14 days.",
        ),
        _column(
            name="unique_referrals",
            dtype=int,
            description="Unique number of referrals over the last 14 days.",
        ),
        _column(name="partition_key", dtype=str, description=PARTITION_KEY_DESCRIPTION),
    ],
    description=(
        "Top 10 external referrers to the PUDL GitHub repository over a "
        "trailing 14-day window."
    ),
    primary_key=["metrics_date", "referrer"],
)

# See: https://docs.github.com/en/rest/metrics/traffic?apiVersion=2022-11-28#get-top-referral-paths
core_github_popular_paths = _table_schema(
    name="core_github_popular_paths",
    columns=[
        _column(
            name="metrics_date",
            dtype=Timestamp,
            description="The date for each metrics snapshot.",
        ),
        _column(
            name="path",
            dtype=str,
            description="One of the ten most popular Github paths on a given date.",
        ),
        _column(name="title", dtype=str, description="Full title of the Github path."),
        _column(
            name="total_views",
            dtype=int,
            description="Total views of the path over the last 14 days.",
        ),
        _column(
            name="unique_views",
            dtype=int,
            description="Unique views of the path over the last 14 days.",
        ),
        _column(name="partition_key", dtype=str, description=PARTITION_KEY_DESCRIPTION),
    ],
    description=(
        "Top 10 most-viewed paths in the PUDL GitHub repository over a "
        "trailing 14-day window."
    ),
    primary_key=["metrics_date", "path"],
)

# See https://docs.github.com/en/rest/metrics/traffic?apiVersion=2022-11-28#get-repository-clones
core_github_clones = _table_schema(
    name="core_github_clones",
    columns=[
        _column(
            name="metrics_date",
            dtype=Timestamp,
            description="The date for each metrics snapshot.",
        ),
        _column(
            name="total_clones",
            dtype=int,
            description="Total number of clones of the PUDL repository over the last 14 days.",
        ),
        _column(
            name="unique_clones",
            dtype=int,
            description="Unique number of clones of the PUDL repository over the last 14 days.",
        ),
        _column(name="partition_key", dtype=str, description=PARTITION_KEY_DESCRIPTION),
    ],
    description=(
        "Daily count of clones of the PUDL GitHub repository over a "
        "trailing 14-day window."
    ),
    primary_key=["metrics_date"],
)

# See docs: https://docs.github.com/en/rest/metrics/traffic?apiVersion=2022-11-28#get-page-views
core_github_views = _table_schema(
    name="core_github_views",
    columns=[
        _column(
            name="metrics_date",
            dtype=Timestamp,
            description="The date for each metrics snapshot.",
        ),
        _column(
            name="total_views",
            dtype=int,
            description="Total views of the repository over the last 14 days.",
        ),
        _column(
            name="unique_views",
            dtype=int,
            description="Unique views of the repository over the last 14 days.",
        ),
        _column(name="partition_key", dtype=str, description=PARTITION_KEY_DESCRIPTION),
    ],
    description=(
        "Daily count of views of the PUDL GitHub repository over a "
        "trailing 14-day window."
    ),
    primary_key=["metrics_date"],
)

# See docs: https://docs.github.com/en/rest/repos/forks
core_github_forks = _table_schema(
    name="core_github_forks",
    columns=[
        _column(
            name="id",
            dtype=int,
            description="The unique identifier for each fork.",
        ),
        _column(
            name="node_id",
            dtype=str,
            description="The global node ID of the fork in Github.",
        ),
        _column(name="name", dtype=str, description="Name of fork."),
        _column(
            name="full_name",
            dtype=str,
            description="Full name of fork, including repository.",
        ),
        _column(name="private", dtype=bool, description="Is this fork private?"),
        _column(name="owner", dtype=str, description="Metadata about the owner."),
        _column(name="description", dtype=str, description="Description of the fork."),
        _column(
            name="url",
            dtype=str,
            description="API link to the forked repoitory.",
        ),
        _column(
            name="created_at",
            dtype=Timestamp,
            description="Time the repository was created, in UTC.",
        ),
        _column(
            name="updated_at",
            dtype=Timestamp,
            description="Time the repository was last updated, in UTC.",
        ),
        _column(
            name="pushed_at",
            dtype=Timestamp,
            description="Time of the last pushed commit, in UTC.",
        ),
        _column(
            name="homepage",
            dtype=str,
            description="Home page of the repository.",
        ),
        _column(name="size_kb", dtype=int, description="Size in KB of the repository."),
        _column(
            name="stargazers_count",
            dtype=int,
            description="Count of how many people have starred the repository.",
        ),
        _column(
            name="watchers_count",
            dtype=int,
            description="Count of how many people are watching the repository.",
        ),
        _column(name="language", dtype=str, description="Repository language."),
        _column(
            name="has_issues",
            dtype=bool,
            description="Does the repository have issues?",
        ),
        _column(
            name="has_projects",
            dtype=bool,
            description="Does the repository have projects?",
        ),
        _column(
            name="has_downloads",
            dtype=bool,
            description="Does the repository have downloads?",
        ),
        _column(
            name="has_wiki",
            dtype=bool,
            description="Does the repository have a wiki?",
        ),
        _column(
            name="has_pages",
            dtype=bool,
            description="Does the repository have pages?",
        ),
        _column(
            name="has_discussions",
            dtype=bool,
            description="Does the repository have discussions?",
        ),
        _column(
            name="has_pull_requests",
            dtype=bool,
            description="Does the repository have pull requests?",
        ),
        _column(
            name="forks_count",
            dtype=int,
            description="Count of forks of the forked repository.",
        ),
        _column(
            name="archived", dtype=bool, description="Is this repository archived?"
        ),
        _column(
            name="disabled", dtype=bool, description="Is this repository disabled?"
        ),
        _column(name="license", dtype=str, description="License of the repository."),
        _column(
            name="allow_forking",
            dtype=bool,
            description="Does the repository allow forking?",
        ),
        _column(
            name="is_template",
            dtype=bool,
            description="Is the repository a template?",
        ),
        _column(
            name="web_commit_signoff_required",
            dtype=bool,
            description="Does the repository require signoffs for web-based commits?",
        ),
        _column(
            name="topics",
            dtype=str,
            description="A list of topics associated with the repository.",
        ),
        _column(
            name="visibility",
            dtype=str,
            description="The visibility setting of the repository.",
        ),
        _column(
            name="forks",
            dtype=int,
            description="How many forks are there for this repository?",
        ),
        _column(
            name="open_issues",
            dtype=int,
            description="How many open issues are there in this repository?",
        ),
        _column(
            name="watchers",
            dtype=int,
            description="How many people are watching this repository?",
        ),
        _column(
            name="default_branch",
            dtype=str,
            description="The default branch of the repository.",
        ),
        _column(
            name="permissions",
            dtype=str,
            description="Permissions settings on the repository.",
        ),
    ],
    description="Snapshot of all forks of the PUDL GitHub repository.",
    primary_key=["id"],
)

# See docs: https://docs.github.com/en/rest/activity/starring
core_github_stargazers = _table_schema(
    name="core_github_stargazers",
    columns=[
        _column(
            name="id",
            dtype=int,
            description="The unique identifier for each stargazer.",
        ),
        _column(
            name="starred_at",
            dtype=Timestamp,
            description="When the user starred the repository, in UTC.",
        ),
        _column(name="login", dtype=str, description="Github username."),
        _column(
            name="node_id",
            dtype=str,
            description="The global node ID of the fork in Github.",
        ),
        _column(name="url", dtype=str, description="API link to the user account."),
        _column(
            name="html_url",
            dtype=str,
            description="HTML link to the user account.",
        ),
        _column(
            name="followers_url",
            dtype=str,
            description="API link to the user's followers.",
        ),
        _column(
            name="following_url",
            dtype=str,
            description="API link to a list of users that the user is following.",
        ),
        _column(
            name="gists_url",
            dtype=str,
            description="API link to a list of the user's gists.",
        ),
        _column(
            name="starred_url",
            dtype=str,
            description="API link to a list of the user's starred repositories.",
        ),
        _column(
            name="subscriptions_url",
            dtype=str,
            description="API link to a list of the user's subscriptions.",
        ),
        _column(
            name="organizations_url",
            dtype=str,
            description="API link to a list of the user's organizations.",
        ),
        _column(
            name="repos_url",
            dtype=str,
            description="API link to a list of the user's repositories.",
        ),
        _column(
            name="events_url",
            dtype=str,
            description="API link to a list of the user's events.",
        ),
        _column(
            name="received_events_url",
            dtype=str,
            description="API link to a list of the user's received events.",
        ),
        _column(name="type", dtype=str, description="Type of entity (e.g., user)."),
        _column(
            name="site_admin", dtype=bool, description="Is this user a site admin?"
        ),
    ],
    description="Snapshot of all users who have starred the PUDL GitHub repository.",
    primary_key=["id"],
)

# See docs: https://docs.github.com/en/rest/activity/starring
core_github_star_history = _table_schema(
    name="core_github_star_history",
    columns=[
        _column(
            name="metrics_date",
            dtype=Timestamp,
            description=(
                "The day the stars were given, as grouped by GitHub. In November 2026 "
                "these matched days in US Pacific time."
            ),
        ),
        _column(
            name="new_stars",
            dtype=int,
            description="Number of current stars that were given on this day.",
            nullable=False,
        ),
        _column(
            name="total_stars",
            dtype=int,
            description=(
                "Number of current stars that had been given by the end of this day. "
                "Stars that were later removed are not counted."
            ),
            nullable=False,
        ),
    ],
    description="Daily history of the stars given to the PUDL GitHub repository.",
    primary_key=["metrics_date"],
)

# See: https://zenodo.org/help/statistics
core_zenodo_logs = _table_schema(
    name="core_zenodo_logs",
    columns=[
        _column(
            name="metrics_date",
            dtype=Timestamp,
            description="The date when the metadata was reported.",
        ),
        _column(
            name="version",
            dtype=str,
            description="The version (e.g. 10.0.0) of the dataset record.",
        ),
        _column(
            name="dataset_slug",
            dtype=str,
            description="The shorthand for the dataset being archived. Matches the pudl_archiver repository dataset slugs when the dataset is archived by the PUDL archiver.",
        ),
        _column(
            name="dataset_downloads",
            dtype=int,
            description="The total number of downloads for the entire dataset. A total download is a user (human or machine) downloading a file from a record, excluding double-clicks and robots. If a record has multiple files and you download all files, each file counts as one download.",
        ),
        _column(
            name="dataset_unique_downloads",
            dtype=int,
            description="The total number of unique downloads for the entire dataset. A unique download is defined as one or more file downloads from files of a single record by a user within a 1-hour time-window. This means that if one or more files of the same record were downloaded multiple times by the same user within the same time-window, it is considered to be one unique download.",
        ),
        _column(
            name="dataset_views",
            dtype=int,
            description="The total number of views for the entire dataset. A total view is a user (human or machine) visiting a record, excluding double-clicks and robots.",
        ),
        _column(
            name="dataset_unique_views",
            dtype=int,
            description="The total number of unique downloads for the entire dataset. A unique view is defined as one or more visits by a user within a 1-hour time-window. This means that if the same record was accessed multiple times by the same user within the same time-window, Zenodo considers it as one unique view.",
        ),
        _column(
            name="version_downloads",
            dtype=int,
            description="The total number of downloads for the version. A total download is a user (human or machine) downloading a file from a record, excluding double-clicks and robots. If a record has multiple files and you download all files, each file counts as one download.",
        ),
        _column(
            name="version_unique_downloads",
            dtype=int,
            description="The total number of unique downloads for the version. A unique download is defined as one or more file downloads from files of a single record by a user within a 1-hour time-window. This means that if one or more files of the same record were downloaded multiple times by the same user within the same time-window, it is considered to be one unique download.",
        ),
        _column(
            name="version_views",
            dtype=int,
            description="The total number of views for the version. A total view is a user (human or machine) visiting a record, excluding double-clicks and robots.",
        ),
        _column(
            name="version_unique_views",
            dtype=int,
            description="The total number of unique downloads for the version. A unique view is defined as one or more visits by a user within a 1-hour time-window. This means that if the same record was accessed multiple times by the same user within the same time-window, Zenodo considers it as one unique view.",
        ),
        _column(
            name="version_title",
            dtype=str,
            description="The name of the version in Zenodo.",
        ),
        _column(
            name="version_id",
            dtype=int,
            description="The unique ID of the Zenodo version. This is identical to the version DOI.",
        ),
        _column(
            name="version_record_id",
            dtype=int,
            description="The record ID of the Zenodo version. This is identical to the version ID.",
        ),
        _column(
            name="concept_record_id",
            dtype=int,
            description="The concept record ID. This is shared between all versions of a record.",
        ),
        _column(
            name="version_creation_date",
            dtype=Timestamp,
            description="The datetime the record was created.",
        ),
        _column(
            name="version_last_modified_date",
            dtype=Timestamp,
            description="The datetime the record was last modified.",
        ),
        _column(
            name="version_last_updated_date",
            dtype=Timestamp,
            description="The datetime the record was last updated.",
        ),
        _column(
            name="version_publication_date",
            dtype=Timestamp,
            description="The date that the version was published.",
        ),
        _column(
            name="version_doi",
            dtype=str,
            description="The DOI of the Zenodo version.",
        ),
        _column(
            name="concept_record_doi",
            dtype=str,
            description="The DOI of the Zenodo concept record.",
        ),
        _column(
            name="version_doi_url",
            dtype=str,
            description="The DOI link of the Zenodo version.",
        ),
        _column(
            name="version_status",
            dtype=str,
            description="The status of the Zenodo version.",
        ),
        _column(
            name="version_state",
            dtype=str,
            description="The state of the Zenodo version.",
        ),
        _column(
            name="version_submitted",
            dtype=bool,
            description="Is the version submitted?",
        ),
        _column(
            name="version_description",
            dtype=str,
            description="The description of the version.",
        ),
        _column(name="partition_key", dtype=str, description=PARTITION_KEY_DESCRIPTION),
        _column(
            name="software_hash_id",
            dtype=str,
            description="A Software Heritage Software Hash ID (SWHID).",
        ),
    ],
    description=(
        "Daily snapshot of download and view statistics for PUDL's archived "
        "Zenodo datasets and versions."
    ),
    # A daily snapshot: the same version_id recurs once per day it's tracked,
    # matching the ("metrics_date", "version_id") index zenodo.py itself asserts
    # is unique. version_id alone is duplicated in most partitions.
    primary_key=["metrics_date", "version_id"],
)

core_eel_hole_log_ins = _table_schema(
    name="core_eel_hole_log_ins",
    columns=[
        _column(
            name="insert_id",
            dtype=str,
            description="A unique identifier for the log entry.",
        ),
        _column(
            name="user_id",
            dtype=str,
            description=LOGGED_IN_USER_ID_DESCRIPTION,
            nullable=False,
        ),
        _column(
            name="user_domain",
            dtype=str,
            description=(
                "User's email domain - the part of a user's email address that "
                "follows the '@' symbol."
            ),
            nullable=False,
        ),
        _column(
            name="timestamp",
            dtype=Timestamp,
            description="The time the event described by the log entry occurred.",
        ),
        _column(
            name="next_url",
            dtype=str,
            description=(
                "The page the user was sent to after logging in, which is the page "
                "they were trying to reach when asked to log in (e.g. a table "
                "preview or a search)."
            ),
        ),
        _column(
            name="is_new_user",
            dtype=bool,
            description="Whether this log-in created the user's account.",
        ),
        _column(
            name="session_id",
            dtype=str,
            description=(
                "A session ID for a logged in user. A new session is created after "
                "a user has been inactive for 30 minutes."
            ),
            nullable=False,
        ),
        _column(name="partition_key", dtype=str, description=PARTITION_KEY_DESCRIPTION),
    ],
    description=(
        "Log-ins to PUDL's data viewer (the eel hole), recorded when a user returns "
        "from Auth0 to the Eel Hole."
    ),
    primary_key=["insert_id"],
)

core_eel_hole_searches = _table_schema(
    name="core_eel_hole_searches",
    columns=[
        _column(
            name="insert_id",
            dtype=str,
            description="A unique identifier for the log entry.",
        ),
        _column(
            name="user_id",
            dtype=str,
            description=ANONYMOUS_USER_ID_DESCRIPTION,
        ),
        _column(
            name="user_domain",
            dtype=str,
            description="User's email domain - the part of a user's email address that follows the '@' symbol.",
        ),
        _column(
            name="timestamp",
            dtype=Timestamp,
            description="The time the event described by the log entry occurred.",
        ),
        _column(
            name="query",
            dtype=str,
            description="What did a user type into the search box? This logs periodically, so multiple partial search queries may be logged as someone is typing.",
        ),
        _column(name="url", dtype=str, description="What endpoint is a user hitting?"),
        _column(
            name="session_id",
            dtype=str,
            description="A session ID for a logged in user. A new session is created after a user has been inactive for 30 minutes.",
        ),
        _column(name="partition_key", dtype=str, description=PARTITION_KEY_DESCRIPTION),
    ],
    description="Search query events recorded by PUDL's data viewer (the eel hole).",
    primary_key=["insert_id"],
)


_eel_hole_preview_columns = [
    _column(
        name="insert_id",
        dtype=str,
        description="A unique identifier for the log entry.",
    ),
    _column(
        name="user_id",
        dtype=str,
        description=(
            "The unique ID of the logged-in user. Always set, because /api/duckdb "
            "requires login."
        ),
        nullable=False,
    ),
    _column(
        name="user_domain",
        dtype=str,
        description=LOGGED_IN_USER_DOMAIN_DESCRIPTION,
        nullable=False,
    ),
    _column(
        name="timestamp",
        dtype=Timestamp,
        description="The time the event described by the log entry occurred.",
    ),
    _column(name="url", dtype=str, description="What endpoint is a user hitting?"),
    _column(
        name="params_name",
        dtype=str,
        description="The name of the table being queried using DuckDB.",
    ),
    _column(name="params_page", dtype=int, description="The page of the query."),
    _column(
        name="params_per_page",
        dtype=int,
        description="The number of records returned per DuckDB query. This is set by us, so it should be expected to hold constant without our intervention.",
    ),
    _column(
        name="params_filters",
        dtype=str,
        description=(
            "The filters a user applied to the query, as a JSON array with one object "
            "per filter, in the order they were applied. Each object has the keys "
            "field_name (the variable being filtered), field_type (text, number, "
            "bigint or date), operation (e.g. equals, contains, greaterThan, inRange), value "
            "(e.g. 2017, 'natural gas') and value_to (the upper bound of an inRange "
            "filter). Null when the query had no filters."
        ),
    ),
    _column(
        name="session_id",
        dtype=str,
        description=(
            "A session ID for a logged in user. A new session is created after a user "
            "has been inactive for 30 minutes."
        ),
        nullable=False,
    ),
    _column(name="partition_key", dtype=str, description=PARTITION_KEY_DESCRIPTION),
]
"""Columns shared by core_eel_hole_{previews,downloads,duckdb_other}."""

core_eel_hole_previews = _table_schema(
    name="core_eel_hole_previews",
    columns=_eel_hole_preview_columns,
    description=(
        "DuckDB data preview query events recorded by PUDL's data viewer "
        "(the eel hole)."
    ),
    primary_key=["insert_id"],
)

core_eel_hole_downloads = _table_schema(
    name="core_eel_hole_downloads",
    columns=_eel_hole_preview_columns,
    description="Parquet download events recorded by PUDL's data viewer (the eel hole).",
    primary_key=["insert_id"],
)

core_eel_hole_user_settings_updates = _table_schema(
    name="core_eel_hole_user_settings_updates",
    columns=[
        _column(
            name="insert_id",
            dtype=str,
            description="A unique identifier for the log entry.",
        ),
        _column(
            name="user_id",
            dtype=str,
            description=LOGGED_IN_USER_ID_DESCRIPTION,
            nullable=False,
        ),
        _column(
            name="user_domain",
            dtype=str,
            description=LOGGED_IN_USER_DOMAIN_DESCRIPTION,
            nullable=False,
        ),
        _column(
            name="timestamp",
            dtype=Timestamp,
            description="The time the event described by the log entry occurred.",
        ),
        _column(
            name="accepted",
            dtype=bool,
            description="Has a user accepted the privacy policy?",
        ),
        _column(
            name="newsletter",
            dtype=bool,
            description="Has a user subscribed to the newsletter?",
        ),
        _column(
            name="outreach",
            dtype=bool,
            description="Has a user agreed to be contacted for further discussion about PUDL?",
        ),
        _column(name="partition_key", dtype=str, description=PARTITION_KEY_DESCRIPTION),
    ],
    description=(
        "User privacy/newsletter/outreach setting updates recorded by PUDL's "
        "data viewer (the eel hole)."
    ),
    primary_key=["insert_id"],
)

core_eel_hole_duckdb_other = _table_schema(
    name="core_eel_hole_duckdb_other",
    columns=_eel_hole_preview_columns,
    description=(
        "DuckDB query events recorded by PUDL's data viewer (the eel hole) that "
        "don't match the expected format of either a table preview or a CSV "
        "download (the Eel Hole's grid requests a fixed page size for each). These "
        "are likely hand-built or automated requests rather than ordinary use."
    ),
    primary_key=["insert_id"],
)

core_eel_hole_table_views = _table_schema(
    name="core_eel_hole_table_views",
    columns=[
        _column(
            "insert_id",
            str,
            "A unique identifier for the log entry.",
        ),
        _column(
            "user_id",
            str,
            ANONYMOUS_USER_ID_DESCRIPTION,
        ),
        _column(
            "user_domain",
            str,
            "User's email domain - the part of a user's email address that follows the '@' symbol.",
        ),
        _column(
            "timestamp",
            Timestamp,
            "The time the event described by the log entry occurred.",
        ),
        _column(
            "package",
            str,
            "The package containing the previewed table (e.g. 'pudl').",
        ),
        _column(
            "table_name",
            str,
            "The name of the table whose preview page was viewed.",
        ),
        _column(
            "data_partition",
            str,
            "The data partition being previewed (e.g. a FERC EQR quarter). "
            "Currently, only FERC EQR is partitioned this way. Not to be "
            "confused with partition_key, which is the time-based partition "
            "describing the date range the metrics were observed in.",
        ),
        _column(
            "session_id",
            str,
            "A session ID for a logged in user. A new session is created after a user has been inactive for 30 minutes.",
        ),
        _column("partition_key", str, PARTITION_KEY_DESCRIPTION),
    ],
    description=(
        "Requests to a table's /preview/<package>/<table_name> page, recorded by "
        "PUDL's data viewer (the eel hole) before the table is looked up. This "
        "includes anonymous visitors, bots, and names that aren't tables; "
        "user_id is null for anonymous requests."
    ),
    primary_key=["insert_id"],
)

core_eel_hole_verify_email_requests = _table_schema(
    name="core_eel_hole_verify_email_requests",
    columns=[
        _column(
            "insert_id",
            str,
            "A unique identifier for the log entry.",
        ),
        _column(
            "user_id",
            str,
            LOGGED_IN_USER_ID_DESCRIPTION,
            nullable=False,
        ),
        _column(
            "user_domain",
            str,
            LOGGED_IN_USER_DOMAIN_DESCRIPTION,
            nullable=False,
        ),
        _column(
            "timestamp",
            Timestamp,
            "The time the event described by the log entry occurred.",
        ),
        _column("partition_key", str, PARTITION_KEY_DESCRIPTION),
    ],
    description=(
        "Successful requests to send a logged-in user an email-verification "
        "link, recorded by PUDL's data viewer (the eel hole)."
    ),
    primary_key=["insert_id"],
)

_eel_hole_verify_email_failure_columns = [
    _column(
        "insert_id",
        str,
        "A unique identifier for the log entry.",
    ),
    _column(
        "user_id",
        str,
        LOGGED_IN_USER_ID_DESCRIPTION,
        nullable=False,
    ),
    _column(
        "user_domain",
        str,
        LOGGED_IN_USER_DOMAIN_DESCRIPTION,
        nullable=False,
    ),
    _column(
        "timestamp",
        Timestamp,
        "The time the event described by the log entry occurred.",
    ),
    _column("status_code", int, "Auth0's HTTP response status code."),
    _column("partition_key", str, PARTITION_KEY_DESCRIPTION),
]
"""Fields shared by core_eel_hole_verify_email_failures and
core_eel_hole_email_verification_refresh_failures."""

core_eel_hole_verify_email_failures = _table_schema(
    name="core_eel_hole_verify_email_failures",
    columns=_eel_hole_verify_email_failure_columns,
    description=(
        "Failed attempts to send a logged-in user an email-verification link "
        "(Auth0 rejected the request), recorded by PUDL's data viewer (the eel "
        "hole)."
    ),
    primary_key=["insert_id"],
)

core_eel_hole_email_verification_refresh_failures = _table_schema(
    name="core_eel_hole_email_verification_refresh_failures",
    columns=_eel_hole_verify_email_failure_columns,
    description=(
        "Failed attempts to refresh a logged-in user's email-verification "
        "status from Auth0 (distinct from a failure to send the verification "
        "email in the first place), recorded by PUDL's data viewer (the eel "
        "hole)."
    ),
    primary_key=["insert_id"],
)

usage_metrics_schemas: dict[str, pandera.DataFrameSchema] = {
    cast(str, schema.name): schema  # _table_schema always sets the name
    for schema in [
        core_s3_logs,
        out_s3_daily_summary_by_table,
        out_s3_daily_summary_by_user,
        out_s3_daily_summary_by_db,
        core_kaggle_logs,
        core_github_popular_referrers,
        core_github_popular_paths,
        core_github_clones,
        core_github_views,
        core_github_forks,
        core_github_stargazers,
        core_github_star_history,
        core_zenodo_logs,
        core_eel_hole_log_ins,
        core_eel_hole_searches,
        core_eel_hole_previews,
        core_eel_hole_downloads,
        core_eel_hole_duckdb_other,
        core_eel_hole_table_views,
        core_eel_hole_user_settings_updates,
        core_eel_hole_verify_email_requests,
        core_eel_hole_verify_email_failures,
        core_eel_hole_email_verification_refresh_failures,
    ]
}
