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

MODIFIED BEHAVIOR:
- Ingest Dagster ASSETS instead of JOBS/PIPELINES.
- We still emit OpenMetadata Pipeline entities because this is a PipelineServiceSource.
- Each Dagster assetKey becomes one OM Pipeline.
- Tasks are derived from Dagster asset.opNames (or fallback single task).
- Pipeline status (runs/stepStats) is disabled (job-centric, not asset-centric).
- Lineage uses asset dependency graph (assetNodes.dependencies), resolved to OM tables.
"""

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
from metadata.utils.helpers import clean_uri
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

    MODIFIED:
    - The "pipelines list" is now a list of Dagster assets.
    """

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

    # ---------------------------
    # TASK EXTRACTION (MODIFIED FOR ASSETS)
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
        MODIFIED:
        pipeline_name is an asset key string now.
        Build tasks from DagsterAssetNode.opNames (if present).
        """
        asset = getattr(self, "_asset_by_key", {}).get(pipeline_name)
        if not asset:
            return None

        ops = asset.opNames or []
        if not ops:
            ops = [pipeline_name]  # fallback: single task

        task_list: List[Task] = []
        for op in ops:
            try:
                task_list.append(
                    Task(
                        name=op,
                        displayName=op,
                        downstreamTasks=None,  # optional: could derive from dependencies, but skip for now
                        sourceUrl=self.get_source_url(
                            pipeline_name=pipeline_name, task_name=None
                        ),
                    )
                )
            except Exception as exc:
                logger.debug(traceback.format_exc())
                logger.warning(f"Error creating task for asset {pipeline_name}:{op}: {exc}")

        return task_list or None

    # ---------------------------
    # PIPELINE ENTITY (UNCHANGED SHAPE)
    # ---------------------------

    def yield_pipeline(
        self, pipeline_details: DagsterPipeline
    ) -> Iterable[Either[CreatePipelineRequest]]:
        """
        Convert a Dagster ASSET into an OM Pipeline entity.
        pipeline_details.name is assetKey string.
        """
        try:
            pipeline_request = CreatePipelineRequest(
                name=EntityName(pipeline_details.id.replace(":", "")),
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
    # PIPELINE STATUS (DISABLED IN ASSET MODE)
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
        MODIFIED: Disabled for asset ingestion.
        """
        if False:
            yield  # keeps generator type
        return

    # ---------------------------
    # LINEAGE (MODIFIED: PER ASSET KEY)
    # ---------------------------

    def yield_pipeline_lineage_details(
        self, pipeline_details: DagsterPipeline
    ) -> Iterable[Either[AddLineageRequest]]:
        """
        Extract lineage between resolved OM tables based on Dagster asset dependencies.

        MODIFIED:
        - pipeline_details.name is an asset key string.
        - We add table->table lineage for dependencies of THIS asset.
        """
        try:
            pipeline_fqn = fqn.build(
                metadata=self.metadata,
                entity_type=Pipeline,
                service_name=self.context.get().pipeline_service,
                pipeline_name=self.context.get().pipeline,
            )

            pipeline_entity = self.metadata.get_by_name(entity=Pipeline, fqn=pipeline_fqn)
            if not pipeline_entity:
                logger.warning(f"Pipeline entity not found for FQN: {pipeline_fqn}")
                return

            assets = self.client.get_assets(
                repository_name=self.context.get().repository_name,
                repository_location=self.context.get().repository_location,
            )
            if not assets:
                return

            asset_by_key = {a.assetKey.to_string(): a for a in assets}

            target_asset = asset_by_key.get(pipeline_details.name)
            if not target_asset:
                return

            lineage_details = LineageDetails(
                pipeline=EntityReference(id=pipeline_entity.id.root, type="pipeline"),
                source=LineageSource.PipelineLineage,
            )

            to_result = self._resolve_asset_to_table(
                target_asset, self.get_db_service_names() or ["*"]
            )
            if not to_result.is_resolved:
                return

            for dependency in target_asset.dependencies or []:
                if not dependency.asset:
                    continue

                dep_key = dependency.asset.assetKey.to_string()
                dep_asset = asset_by_key.get(dep_key)
                if not dep_asset:
                    continue

                from_result = self._resolve_asset_to_table(
                    dep_asset, self.get_db_service_names() or ["*"]
                )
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
    # LISTING (MODIFIED: LIST ASSETS)
    # ---------------------------

    def get_pipelines_list(self) -> Iterable[DagsterPipeline]:
        """
        MODIFIED:
        Return a list of Dagster assets instead of jobs/pipelines.
        """
        try:
            repos = self.client.get_repositories()
            if not repos:
                logger.error("Dagster returned no repositories.")
                raise WorkflowFatalError("Unable to get assets list: repositories query failed")

            # cache for task building
            self._asset_by_key = {}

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
                    logger.warning(f"No assets fetched for {repo_name}@{repo_location} (skipping)")
                    continue

                for asset in assets:
                    asset_name = asset.assetKey.to_string()
                    self._asset_by_key[asset_name] = asset

                for asset in assets:
                    asset_name = asset.assetKey.to_string()

                    # reuse pipelineFilterPattern for assets
                    if filter_by_pipeline(self.source_config.pipelineFilterPattern, asset_name):
                        self.status.filter(asset_name, "Asset Filtered Out")
                        continue

                    yield DagsterPipeline(
                        id=asset.id,
                        name=asset_name,
                        description=asset.description,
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
        MODIFIED:
        The old implementation built a JOB URL. In asset mode, we cannot reliably
        build an asset UI URL without knowing your Dagster Cloud asset route.
        Return None to avoid broken links.

        If you want a generic link, you can return:
          f"{clean_uri(self.service_connection.host)}/assets"
        """
        try:
            return None
        except Exception as exc:
            logger.debug(traceback.format_exc())
            logger.warning(f"Error to get source url: {exc}")
        return None

    # ---------------------------
    # Asset resolution helpers (unchanged)
    # ---------------------------

    def _resolve_asset_to_table(
        self, asset: DagsterAssetNode, db_services: List[str]
    ) -> TableResolutionResult:
        asset_key_str = asset.assetKey.to_string()

        parts = asset.assetKey.path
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
            return TableResolutionResult()

        if not database or not schema:
            metadata_parts = self._parse_asset_from_materialization(asset)
            if metadata_parts:
                database = database or metadata_parts.get("database")
                schema = schema or metadata_parts.get("schema")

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

                table_entity = self.metadata.get_by_name(entity=Table, fqn=table_fqn)
                if table_entity:
                    return TableResolutionResult(
                        table_fqn=table_fqn, table_entity=table_entity
                    )
            except Exception as exc:
                logger.debug(f"Failed to resolve for service {service_name}: {exc}")

        return TableResolutionResult()

    def _parse_asset_from_materialization(
        self, asset: DagsterAssetNode
    ) -> Optional[Dict[str, str]]:
        if not asset.assetMaterializations:
            return None

        materialization = asset.assetMaterializations[0]
        if not materialization.metadataEntries:
            return None

        metadata_map = {}
        for entry in materialization.metadataEntries:
            label = entry.label.lower()
            if label in ["database", "db", "database_name"]:
                metadata_map["database"] = entry.text
            elif label in ["schema", "schema_name"]:
                metadata_map["schema"] = entry.text
            elif label in ["table", "table_name"]:
                metadata_map["table"] = entry.text

        return metadata_map if metadata_map.get("table") else None
