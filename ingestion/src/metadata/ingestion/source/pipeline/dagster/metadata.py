#  Copyright 2025 Collate
#  Licensed under the Collate Community License, Version 1.0 (the "License");
#  you may not use this file except in compliance with the License.
#  You may obtain a copy of the License at
#  https://github.com/open-metadata/OpenMetadata/blob/main/ingestion/LICENSE
#  Unless required by applicable law or agreed to in writing, software
#  distributed under the License is distributed on an "AS IS" BASIS,
#  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
#  See the License for the specific language governing permissions and
#  limitations under the License.

"""
Dagster source to extract metadata from Dagster Cloud.

ASSET-FIRST INGESTION (instead of jobs/pipelines):
- Each Dagster assetKey becomes one OM Pipeline entity (this is a PipelineServiceSource).
- Tasks are derived from Dagster asset.opNames (or a fallback single task).
- Pipeline status is disabled (job-centric).
- Lineage is built from asset dependency graph (assetNodes.dependencies) resolved to OM tables.

PERFORMANCE IMPROVEMENTS (KEEP LINEAGE PRIMARY GOAL):
- Cache assets per repo to avoid re-querying Dagster for every asset during lineage.
- Cache assetKey->TableResolutionResult and tableFQN->Table entity to avoid hammering OM APIs.
- Cache asset graph per repo to avoid rebuilding dicts per asset.

NAME LENGTH FIX (CRITICAL):
- OpenMetadata API enforces query param name length 1..256.
- Some Dagster asset keys become huge (reserved quotes etc.) and break OM requests.
- We generate a stable, OM-safe, short name (<=200 chars) + hash suffix for Pipeline.name and Task.name.
- The full raw asset key remains in Pipeline.displayName for humans.
"""

import hashlib
import re
import traceback
from typing import Dict, Iterable, List, Optional

from metadata.generated.schema.api.data.createPipeline import CreatePipelineRequest
from metadata.generated.schema.api.lineage.addLineage import AddLineageRequest
from metadata.generated.schema.entity.data.pipeline import (
    Pipeline,
    PipelineStatus,
    StatusType,
    Task,
    TaskStatus,
)
from metadata.generated.schema.entity.data.table import Table
from metadata.generated.schema.entity.services.connections.pipeline.dagsterConnection import (
    DagsterConnection,
)
from metadata.generated.schema.entity.services.ingestionPipelines.status import (
    StackTraceError,
)
from metadata.generated.schema.metadataIngestion.workflow import (
    Source as WorkflowSource,
)
from metadata.generated.schema.type.basic import (
    EntityName,
    FullyQualifiedEntityName,
    Markdown,
    SourceUrl,
    Timestamp,
)
from metadata.generated.schema.type.entityLineage import EntitiesEdge, LineageDetails
from metadata.generated.schema.type.entityLineage import Source as LineageSource
from metadata.generated.schema.type.entityReference import EntityReference
from metadata.ingestion.api.models import Either
from metadata.ingestion.api.step import WorkflowFatalError
from metadata.ingestion.api.steps import InvalidSourceException
from metadata.ingestion.models.ometa_classification import OMetaTagAndClassification
from metadata.ingestion.models.pipeline_status import OMetaPipelineStatus
from metadata.ingestion.ometa.ometa_api import OpenMetadata
from metadata.ingestion.source.pipeline.dagster.models import (
    DagsterAssetNode,
    DagsterPipeline,
    RunStepStats,
    SolidHandle,
    TableResolutionResult,
)
from metadata.ingestion.source.pipeline.pipeline_service import PipelineServiceSource
from metadata.utils import fqn
from metadata.utils.filters import filter_by_pipeline
from metadata.utils.logger import ingestion_logger
from metadata.utils.tag_utils import get_ometa_tag_and_classification, get_tag_labels
from metadata.utils.time_utils import convert_timestamp_to_milliseconds

logger = ingestion_logger()

STATUS_MAP = {
    "success": StatusType.Successful.value,
    "failure": StatusType.Failed.value,
    "queued": StatusType.Pending.value,
}

DAGSTER_TAG_CATEGORY = "DagsterTags"


class DagsterSource(PipelineServiceSource):
    """
    Implements the necessary methods to extract Pipeline metadata from Dagster.

    Modified to ingest assets instead of jobs, with lineage optimizations and
    safe entity naming to avoid OM API name length limits.
    """

    # ---------------------------
    # Construct / init
    # ---------------------------

    @classmethod
    def create(
        cls, config_dict, metadata: OpenMetadata, pipeline_name: Optional[str] = None
    ):
        config: WorkflowSource = WorkflowSource.model_validate(config_dict)
        connection: DagsterConnection = config.serviceConnection.root.config
        if not isinstance(connection, DagsterConnection):
            raise InvalidSourceException(
                f"Expected DagsterConnection, but got {connection}"
            )
        return cls(config, metadata)

    def _ensure_caches(self) -> None:
        if not hasattr(self, "_assets_by_repo"):
            self._assets_by_repo: Dict[str, List[DagsterAssetNode]] = {}
        if not hasattr(self, "_asset_graph_by_repo"):
            self._asset_graph_by_repo: Dict[str, Dict[str, DagsterAssetNode]] = {}
        if not hasattr(self, "_asset_by_key"):
            self._asset_by_key: Dict[str, DagsterAssetNode] = {}
        if not hasattr(self, "_table_cache"):
            self._table_cache: Dict[str, Optional[Table]] = {}
        if not hasattr(self, "_asset_resolution_cache"):
            self._asset_resolution_cache: Dict[str, TableResolutionResult] = {}
        if not hasattr(self, "_db_services_cached"):
            self._db_services_cached: Optional[List[str]] = None

    # ---------------------------
    # Safe naming helpers (FIXES OM name length issue)
    # ---------------------------

    def _safe_entity_name(self, raw: str, max_len: int = 200) -> str:
        """
        Stable OM-safe identifier <= 256 chars (we use <=200 for extra headroom).
        - slugify to [A-Za-z0-9_]
        - truncate
        - append a short hash suffix for stability & uniqueness
        """
        raw = raw or ""

        slug = re.sub(r"[^A-Za-z0-9_]+", "_", raw)
        slug = re.sub(r"_+", "_", slug).strip("_")
        if not slug:
            slug = "dagster_asset"

        h = hashlib.sha1(raw.encode("utf-8")).hexdigest()[:12]
        suffix = f"_{h}"

        keep = max_len - len(suffix)
        if keep < 1:
            keep = 1

        if len(slug) > keep:
            slug = slug[:keep].rstrip("_")

        return f"{slug}{suffix}"

    def _pipeline_name_from_asset(self, asset_key_str: str) -> str:
        return self._safe_entity_name(asset_key_str, max_len=200)

    def _task_name_from_op(self, op_name: str) -> str:
        return self._safe_entity_name(op_name, max_len=200)

    # ---------------------------
    # Helpers for repo filter
    # ---------------------------

    def _get_repository_filter_pattern(self):
        cfg = getattr(self, "source_config", None)
        if not cfg:
            return None
        return getattr(cfg, "repositoryFilterPattern", None)

    def _repo_filtered_out(self, repo_name: str) -> bool:
        pattern = self._get_repository_filter_pattern()
        if not pattern:
            return False
        return filter_by_pipeline(pattern, repo_name)

    def _repo_key(self) -> str:
        return (
            f"{self.context.get().repository_name}@{self.context.get().repository_location}"
        )

    def _get_db_services(self) -> List[str]:
        self._ensure_caches()
        if self._db_services_cached is not None:
            return self._db_services_cached
        self._db_services_cached = self.get_db_service_names() or ["*"]
        return self._db_services_cached

    # ---------------------------
    # TASK EXTRACTION (ASSET MODE)
    # ---------------------------

    def _get_downstream_tasks(self, job: SolidHandle) -> Optional[List[str]]:
        """
        Kept for backward compatibility; unused in asset mode.
        """
        down_stream_tasks = []
        if job.solid:
            for tasks in job.solid.inputs or []:
                if tasks:
                    for task in tasks.dependsOn or []:
                        down_stream_tasks.append(task.solid.name)
        return down_stream_tasks or None

    def _get_task_list(self, pipeline_name: str) -> Optional[List[Task]]:
        """
        pipeline_name is an asset key string now.
        Build tasks from DagsterAssetNode.opNames.
        """
        self._ensure_caches()
        asset = self._asset_by_key.get(pipeline_name)
        if not asset:
            return None

        ops = asset.opNames or []
        if not ops:
            ops = [pipeline_name]  # fallback

        tasks: List[Task] = []
        for op in ops:
            try:
                tasks.append(
                    Task(
                        name=self._task_name_from_op(op),
                        displayName=op,
                        downstreamTasks=None,
                        sourceUrl=self.get_source_url(
                            pipeline_name=pipeline_name, task_name=None
                        ),
                    )
                )
            except Exception as exc:
                logger.debug(traceback.format_exc())
                logger.warning(
                    f"Error creating task for asset {pipeline_name}:{op}: {exc}"
                )
        return tasks or None

    # ---------------------------
    # PIPELINE ENTITY (ASSET-AS-PIPELINE)
    # ---------------------------

    def yield_pipeline(
        self, pipeline_details: DagsterPipeline
    ) -> Iterable[Either[CreatePipelineRequest]]:
        """
        Convert a Dagster asset into an OM Pipeline entity.
        pipeline_details.name is the raw asset key string; we keep it as displayName.
        """
        try:
            safe_name = self._pipeline_name_from_asset(pipeline_details.name)

            pipeline_request = CreatePipelineRequest(
                name=EntityName(safe_name),
                displayName=pipeline_details.name,
                description=(
                    Markdown(pipeline_details.description)
                    if pipeline_details.description
                    else None
                ),
                tasks=self._get_task_list(pipeline_name=pipeline_details.name),
                service=FullyQualifiedEntityName(self.context.get().pipeline_service),
                tags=get_tag_labels(
                    metadata=self.metadata,
                    tags=[self.context.get().repository_name],
                    classification_name=DAGSTER_TAG_CATEGORY,
                    include_tags=self.source_config.includeTags,
                ),
                sourceUrl=self.get_source_url(
                    pipeline_name=pipeline_details.name, task_name=None
                ),
            )
            yield Either(right=pipeline_request)
            self.register_record(pipeline_request=pipeline_request)
        except Exception as exc:
            yield Either(
                left=StackTraceError(
                    name=pipeline_details.name,
                    error=f"Error to yield asset-as-pipeline for {pipeline_details}: {exc}",
                    stackTrace=traceback.format_exc(),
                )
            )

    def yield_tag(
        self, pipeline_details: DagsterPipeline
    ) -> Iterable[Either[OMetaTagAndClassification]]:
        yield from get_ometa_tag_and_classification(
            tags=[self.context.get().repository_name],
            classification_name=DAGSTER_TAG_CATEGORY,
            tag_description="Dagster Tag",
            classification_description="Tags associated with dagster entities",
            include_tags=self.source_config.includeTags,
        )

    # ---------------------------
    # PIPELINE STATUS (DISABLED)
    # ---------------------------

    def _get_task_status(
        self, run: RunStepStats, task_name: str
    ) -> Iterable[Either[OMetaPipelineStatus]]:
        """
        Kept for backward compatibility; unused in asset mode.
        """
        try:
            task_status = TaskStatus(
                name=task_name,
                executionStatus=STATUS_MAP.get(
                    run.status.lower(), StatusType.Pending.value
                ),
                startTime=(
                    round(convert_timestamp_to_milliseconds(run.startTime))
                    if run.startTime
                    else None
                ),
                endTime=(
                    round(convert_timestamp_to_milliseconds(run.endTime))
                    if run.endTime
                    else None
                ),
            )
            pipeline_status = PipelineStatus(
                taskStatus=[task_status],
                executionStatus=STATUS_MAP.get(
                    run.status.lower(), StatusType.Pending.value
                ),
                timestamp=Timestamp(
                    round(convert_timestamp_to_milliseconds(timestamp=run.startTime))
                ),
            )
            pipeline_fqn = fqn.build(
                metadata=self.metadata,
                entity_type=Pipeline,
                service_name=self.context.get().pipeline_service,
                pipeline_name=self.context.get().pipeline,
            )
            pipeline_status_yield = OMetaPipelineStatus(
                pipeline_fqn=pipeline_fqn,
                pipeline_status=pipeline_status,
            )
            yield Either(right=pipeline_status_yield)
        except Exception as exc:
            yield Either(
                left=StackTraceError(
                    name=run.runId,
                    error=f"Error to yield run status for {run}: {exc}",
                    stackTrace=traceback.format_exc(),
                )
            )

    def yield_pipeline_status(
        self, pipeline_details: DagsterPipeline
    ) -> Iterable[Either[OMetaPipelineStatus]]:
        """
        Disabled for asset ingestion (job/step-based).
        """
        if False:
            yield
        return

    # ---------------------------
    # LINEAGE (PRIMARY GOAL)
    # ---------------------------

    def yield_pipeline_lineage_details(
        self, pipeline_details: DagsterPipeline
    ) -> Iterable[Either[AddLineageRequest]]:
        """
        Build table->table lineage for THIS asset's dependencies.

        Performance:
        - Uses cached assets for the repo (no repeated Dagster calls).
        - Uses cached table/entity resolution (no repeated OM calls).
        """
        self._ensure_caches()
        try:
            pipeline_fqn = fqn.build(
                metadata=self.metadata,
                entity_type=Pipeline,
                service_name=self.context.get().pipeline_service,
                pipeline_name=self.context.get().pipeline,
            )
            pipeline_entity = self.metadata.get_by_name(
                entity=Pipeline, fqn=pipeline_fqn
            )
            if not pipeline_entity:
                return

            repo_key = self._repo_key()
            assets = self._assets_by_repo.get(repo_key) or []
            if not assets:
                return

            if repo_key not in self._asset_graph_by_repo:
                self._asset_graph_by_repo[repo_key] = {
                    a.assetKey.to_string(): a for a in assets
                }
            asset_by_key = self._asset_graph_by_repo[repo_key]

            target_asset = asset_by_key.get(pipeline_details.name)
            if not target_asset:
                return

            lineage_details = LineageDetails(
                pipeline=EntityReference(id=pipeline_entity.id.root, type="pipeline"),
                source=LineageSource.PipelineLineage,
            )

            db_services = self._get_db_services()

            to_result = self._resolve_asset_to_table(target_asset, db_services)
            if not to_result.is_resolved:
                return

            for dep in target_asset.dependencies or []:
                if not dep.asset:
                    continue

                dep_key = dep.asset.assetKey.to_string()
                dep_asset = asset_by_key.get(dep_key)
                if not dep_asset:
                    continue

                from_result = self._resolve_asset_to_table(dep_asset, db_services)
                if not from_result.is_resolved:
                    continue

                yield Either(
                    right=AddLineageRequest(
                        edge=EntitiesEdge(
                            fromEntity=EntityReference(
                                id=from_result.table_entity.id,
                                type="table",
                            ),
                            toEntity=EntityReference(
                                id=to_result.table_entity.id,
                                type="table",
                            ),
                            lineageDetails=lineage_details,
                        )
                    )
                )

        except Exception as exc:
            yield Either(
                left=StackTraceError(
                    name=pipeline_details.name,
                    error=f"Error extracting asset lineage: {exc}",
                    stackTrace=traceback.format_exc(),
                )
            )

    # ---------------------------
    # LISTING (ASSETS)
    # ---------------------------

    def get_pipelines_list(self) -> Iterable[DagsterPipeline]:
        """
        Return a list of Dagster assets (as DagsterPipeline-shaped objects).
        Also caches assets per repo to speed up lineage and tasks.
        """
        self._ensure_caches()
        try:
            repos = self.client.get_repositories()
            if not repos:
                logger.error("Dagster returned no repositories.")
                raise WorkflowFatalError(
                    "Unable to get assets list: repositories query failed"
                )

            for repo in repos:
                repo_name = repo.name
                repo_location = repo.location.name if repo.location else None

                if self._repo_filtered_out(repo_name):
                    self.status.filter(repo_name, "Repository Filtered Out")
                    continue

                self.context.get().repository_name = repo_name
                self.context.get().repository_location = repo_location

                assets = self.client.get_assets(
                    repository_name=repo_name,
                    repository_location=repo_location,
                )
                if not assets:
                    logger.warning(
                        f"No assets fetched for {repo_name}@{repo_location} (skipping)"
                    )
                    continue

                repo_key = self._repo_key()
                self._assets_by_repo[repo_key] = assets

                for a in assets:
                    self._asset_by_key[a.assetKey.to_string()] = a

                for a in assets:
                    asset_name = a.assetKey.to_string()
                    if filter_by_pipeline(
                        self.source_config.pipelineFilterPattern,
                        asset_name,
                    ):
                        self.status.filter(asset_name, "Asset Filtered Out")
                        continue

                    yield DagsterPipeline(
                        id=a.id,
                        name=asset_name,
                        description=a.description,
                        solidHandle=None,
                    )

        except WorkflowFatalError:
            raise
        except Exception as exc:
            logger.debug(traceback.format_exc())
            logger.error(f"Unable to get assets list: {exc}")
            raise WorkflowFatalError("Unable to get assets list")

    def get_pipeline_name(self, pipeline_details: DagsterPipeline) -> str:
        return pipeline_details.name

    def get_source_url(
        self, pipeline_name: str, task_name: Optional[str]
    ) -> Optional[SourceUrl]:
        """
        Asset UI URL patterns vary by Dagster Cloud version/setup.
        Returning None avoids broken links.

        If you paste one real asset URL from the Dagster UI, we can implement this.
        """
        try:
            return None
        except Exception as exc:
            logger.debug(traceback.format_exc())
            logger.warning(f"Error to get source url: {exc}")
        return None

    # ---------------------------
    # Asset resolution helpers (OPTIMIZED WITH CACHES)
    # ---------------------------

    def _resolve_asset_to_table(
        self, asset: DagsterAssetNode, db_services: List[str]
    ) -> TableResolutionResult:
        """
        Resolve a Dagster asset to an OM Table entity.

        PERF:
        - Cache asset_key_str -> TableResolutionResult
        - Cache table_fqn -> Table|None
        """
        self._ensure_caches()

        asset_key_str = asset.assetKey.to_string()
        cached = self._asset_resolution_cache.get(asset_key_str)
        if cached is not None:
            return cached

        parts = asset.assetKey.path
        database: Optional[str]
        schema: Optional[str]
        table: Optional[str]

        if len(parts) == 3:
            database, schema, table = parts
        elif len(parts) == 2:
            database = None
            schema, table = parts
        elif len(parts) == 1:
            database = None
            schema = None
            table = parts[0]
        else:
            logger.debug(f"Unexpected asset key format: {asset_key_str}")
            res = TableResolutionResult()
            self._asset_resolution_cache[asset_key_str] = res
            return res

        if not database or not schema:
            metadata_parts = self._parse_asset_from_materialization(asset)
            if metadata_parts:
                database = database or metadata_parts.get("database")
                schema = schema or metadata_parts.get("schema")
                table = table or metadata_parts.get("table")

        if not table:
            res = TableResolutionResult()
            self._asset_resolution_cache[asset_key_str] = res
            return res

        for service_name in db_services or ["*"]:
            try:
                table_fqn = fqn.build(
                    metadata=self.metadata,
                    entity_type=Table,
                    service_name=service_name,
                    database_name=database,
                    schema_name=schema,
                    table_name=table,
                )

                if table_fqn in self._table_cache:
                    table_entity = self._table_cache[table_fqn]
                else:
                    table_entity = self.metadata.get_by_name(entity=Table, fqn=table_fqn)
                    self._table_cache[table_fqn] = table_entity

                if table_entity:
                    res = TableResolutionResult(
                        table_fqn=table_fqn, table_entity=table_entity
                    )
                    self._asset_resolution_cache[asset_key_str] = res
                    return res

            except Exception as exc:
                logger.debug(f"Failed to resolve for service {service_name}: {exc}")

        res = TableResolutionResult()
        self._asset_resolution_cache[asset_key_str] = res
        return res

    def _parse_asset_from_materialization(
        self, asset: DagsterAssetNode
    ) -> Optional[Dict[str, str]]:
        if not asset.assetMaterializations:
            return None

        materialization = asset.assetMaterializations[0]
        if not materialization.metadataEntries:
            return None

        metadata_map: Dict[str, str] = {}
        for entry in materialization.metadataEntries:
            label = (entry.label or "").lower()
            if label in ["database", "db", "database_name"]:
                if entry.text:
                    metadata_map["database"] = entry.text
            elif label in ["schema", "schema_name"]:
                if entry.text:
                    metadata_map["schema"] = entry.text
            elif label in ["table", "table_name"]:
                if entry.text:
                    metadata_map["table"] = entry.text

        return metadata_map if metadata_map.get("table") else None
