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
Dagster source to extract metadata from OM UI.

Optimized for lineage when Dagster asset dependencies are not reliable.
Build lineage using materialization metadata entries such as:

- source_table:  <database>.<schema>.<table>
- current_table: <database>.<schema>.<table>

IMPORTANT CHANGE:
- Table resolution now uses OpenMetadata Search API rather than constructing FQNs.
  This avoids issues where Dagster uses pr001_bronze but OM table is stored in
  pr001_homogenized (or any other db/catalog).

Emits lineage edges:
  1) Table -> Table
  2) Table -> Pipeline
  3) Pipeline -> Table
"""

import hashlib
import re
import traceback
from typing import Dict, Iterable, List, Optional, Tuple

from metadata.generated.schema.api.data.createPipeline import CreatePipelineRequest
from metadata.generated.schema.api.lineage.addLineage import AddLineageRequest
from metadata.generated.schema.entity.data.pipeline import Pipeline, StatusType, Task
from metadata.generated.schema.entity.data.table import Table
from metadata.generated.schema.entity.services.connections.pipeline.dagsterConnection import (
    DagsterConnection,
)
from metadata.generated.schema.entity.services.databaseService import DatabaseService
from metadata.generated.schema.entity.services.ingestionPipelines.status import (
    StackTraceError,
)
from metadata.generated.schema.metadataIngestion.workflow import Source as WorkflowSource
from metadata.generated.schema.type.basic import (
    EntityName,
    FullyQualifiedEntityName,
    Markdown,
    SourceUrl,
)
from metadata.generated.schema.type.entityLineage import EntitiesEdge, LineageDetails
from metadata.generated.schema.type.entityLineage import Source as LineageSource
from metadata.generated.schema.type.entityReference import EntityReference
from metadata.ingestion.api.models import Either
from metadata.ingestion.api.step import WorkflowFatalError
from metadata.ingestion.api.steps import InvalidSourceException
from metadata.ingestion.models.ometa_classification import OMetaTagAndClassification
from metadata.ingestion.ometa.ometa_api import OpenMetadata
from metadata.ingestion.source.pipeline.dagster.models import (
    DagsterAssetNode,
    DagsterPipeline,
    TableResolutionResult,
)
from metadata.ingestion.source.pipeline.pipeline_service import PipelineServiceSource
from metadata.utils import fqn
from metadata.utils.filters import filter_by_pipeline
from metadata.utils.helpers import clean_uri
from metadata.utils.logger import ingestion_logger
from metadata.utils.tag_utils import get_ometa_tag_and_classification, get_tag_labels

logger = ingestion_logger()

DAGSTER_TAG_CATEGORY = "DagsterTags"


class DagsterSource(PipelineServiceSource):
    """
    Ingest Dagster assets as pipelines and establish lineage using
    source_table/current_table materialization metadata.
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
    # Caches
    # ---------------------------

    def _ensure_caches(self) -> None:
        if not hasattr(self, "_assets_by_repo"):
            self._assets_by_repo: Dict[str, List[DagsterAssetNode]] = {}
        if not hasattr(self, "_asset_by_key"):
            self._asset_by_key: Dict[str, DagsterAssetNode] = {}
        if not hasattr(self, "_table_cache"):
            self._table_cache: Dict[str, Optional[Table]] = {}

    # ---------------------------
    # Repo helpers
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

    # ---------------------------
    # DB service auto-discovery
    # ---------------------------

    def get_db_service_names(self) -> List[str]:
        """
        Return configured dbServiceNames if set, otherwise auto-discover
        all database services from the OpenMetadata API.
        """
        configured = super().get_db_service_names()
        if configured:
            return configured

        if not hasattr(self, "_discovered_db_services"):
            self._discovered_db_services: List[str] = [
                str(svc.fullyQualifiedName.root)
                for svc in self.metadata.list_all_entities(
                    entity=DatabaseService, limit=100
                )
                if svc.fullyQualifiedName
            ]
            logger.info(
                f"[LINEAGE] Auto-discovered DB services: {self._discovered_db_services}"
            )

        return self._discovered_db_services

    # ---------------------------
    # Safe entity names
    # ---------------------------

    def _safe_entity_name(self, raw: str, max_len: int = 200) -> str:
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

    # ---------------------------
    # Tasks (lightweight)
    # ---------------------------

    def _get_task_list(self, pipeline_name: str) -> Optional[List[Task]]:
        """
        Minimal task list from asset opNames (if any).
        IMPORTANT: Task.name expects a plain string.
        """
        self._ensure_caches()
        asset = self._asset_by_key.get(pipeline_name)
        if not asset:
            return None

        ops = asset.opNames or []
        if not ops:
            return None

        tasks: List[Task] = []
        for op in ops:
            try:
                tasks.append(
                    Task(
                        name=self._safe_entity_name(op, max_len=200),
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
    # Pipeline entity
    # ---------------------------

    def yield_pipeline(
        self, pipeline_details: DagsterPipeline
    ) -> Iterable[Either[CreatePipelineRequest]]:
        try:
            logger.info(f"[DAGSTER DEBUG] ENTER yield_pipeline name={pipeline_details.name}")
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
                    error=f"Error to yield pipeline for {pipeline_details}: {exc}",
                    stackTrace=traceback.format_exc(),
                )
            )

    def yield_pipeline_status(self, *args, **kwargs):
        """
        PipelineServiceSource requires this method.
        Dagster status ingestion isn't implemented here yet.
        """
        yield from ()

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
    # Search-based table resolution
    # ---------------------------

    @staticmethod
    def _split_dot_table(dot_string: str) -> Optional[Tuple[str, str, str]]:
        """
        Expect at least db.schema.table (but allow extra dots in table name).
        """
        dot_string = (dot_string or "").strip()
        parts = dot_string.split(".")
        if len(parts) < 3:
            return None
        database = parts[0]
        schema = parts[1]
        table = ".".join(parts[2:])
        return database, schema, table

    def _resolve_table_from_dot_notation(
        self, dot_string: str
    ) -> TableResolutionResult:
        """
        Resolve Dagster-provided 'db.schema.table' strings directly to an OM Table entity.

        Since we already know the exact UC tables exist in OpenMetadata, use exact FQN
        construction instead of search.
        """
        self._ensure_caches()
        dot_string = (dot_string or "").strip()

        split = self._split_dot_table(dot_string)
        if not split:
            logger.debug(f"[LINEAGE] Invalid table notation: {dot_string}")
            return TableResolutionResult()

        database, schema, table = split

        cache_key = dot_string.lower()
        if cache_key in self._table_cache and self._table_cache[cache_key]:
            t = self._table_cache[cache_key]
            return TableResolutionResult(
                table_fqn=t.fullyQualifiedName.root,
                table_entity=t,
            )
        
        db_services = self.get_db_service_names() or []
        logger.info(f"[LINEAGE DEBUG] db_services={db_services} dot_string={dot_string}")

        for service_name in db_services:
            try:
                table_fqn = fqn.build(
                    metadata=self.metadata,
                    entity_type=Table,
                    service_name=service_name,
                    database_name=database,
                    schema_name=schema,
                    table_name=table,
                )

                logger.info(f"[LINEAGE DEBUG] trying service={service_name} fqn={table_fqn}")

                table_entity = self.metadata.get_by_name(entity=Table, fqn=table_fqn)

                if table_entity:
                    self._table_cache[cache_key] = table_entity
                    logger.info(f"[LINEAGE] Resolved {dot_string} -> {table_fqn}")
                    return TableResolutionResult(
                        table_fqn=table_fqn,
                        table_entity=table_entity,
                    )

            except Exception as exc:
                logger.debug(
                    f"[LINEAGE] Failed direct resolve for {dot_string} in service {service_name}: {exc}"
                )

        logger.warning(f"[LINEAGE] Could not directly resolve: {dot_string}")
        self._table_cache[cache_key] = None
        return TableResolutionResult()

    # ---------------------------
    # Lineage using source_table/current_table metadata
    # ---------------------------

    def yield_pipeline_lineage_details(
        self, pipeline_details: DagsterPipeline
    ) -> Iterable[Either[AddLineageRequest]]:
        """
        Establish lineage using materialization metadata:
          source_table -> current_table

        Emits:
          1) Table -> Table
          2) Table -> Pipeline
          3) Pipeline -> Table
        """
        self._ensure_caches()
        try:
            logger.info(f"[LINEAGE DEBUG] ENTER yield_pipeline_lineage_details asset={pipeline_details.name}")
            pipeline_fqn = fqn.build(
                metadata=self.metadata,
                entity_type=Pipeline,
                service_name=self.context.get().pipeline_service,
                pipeline_name=self.context.get().pipeline,
            )
            pipeline_entity = self.metadata.get_by_name(entity=Pipeline, fqn=pipeline_fqn)

            logger.info(
                f"[LINEAGE DEBUG] raw={pipeline_details.name} "
                f"safe={self._pipeline_name_from_asset(pipeline_details.name)} "
                f"context={self.context.get().pipeline} "
                f"pipeline_fqn={pipeline_fqn} "
                f"found={bool(pipeline_entity)}"
            )

            if not pipeline_entity:
                logger.warning(
                    f"[LINEAGE] Missing pipeline entity for {pipeline_details.name}"
                )
                return

            repo_key = self._repo_key()
            assets = self._assets_by_repo.get(repo_key) or []
            if not assets:
                logger.warning(f"[LINEAGE] No assets cached for repo {repo_key}")
                return

            asset_by_key = {a.assetKey.to_string(): a for a in assets}
            target_asset = asset_by_key.get(pipeline_details.name)
            if not target_asset:
                logger.debug(f"[LINEAGE] Asset not found in cache: {pipeline_details.name}")
                return
            if not target_asset.assetMaterializations and not target_asset.metadataEntries:
                logger.debug(f"[LINEAGE] No materializations/metadata for asset: {pipeline_details.name}")
                return

            source_table: Optional[str] = None
            current_table: Optional[str] = None

            for entry in target_asset.metadataEntries or []:
                if entry.label == "source_table" and entry.text:
                    source_table = entry.text.strip()
                elif entry.label == "current_table" and entry.text:
                    current_table = entry.text.strip()

            if not source_table or not current_table:
                for mat in target_asset.assetMaterializations or []:
                    st = source_table
                    ct = current_table
                    for entry in mat.metadataEntries or []:
                        if entry.label == "source_table" and entry.text and not st:
                            st = entry.text.strip()
                        elif entry.label == "current_table" and entry.text and not ct:
                            ct = entry.text.strip()
                    if st and ct:
                        source_table, current_table = st, ct
                        break

            logger.info(
                f"[LINEAGE DEBUG] source_table={source_table} current_table={current_table}"
            )

            if not source_table or not current_table:
                logger.debug(
                    f"[LINEAGE] Missing source_table/current_table metadata for {pipeline_details.name}"
                )
                return

            from_result = self._resolve_table_from_dot_notation(source_table)
            to_result = self._resolve_table_from_dot_notation(current_table)

            logger.info(
                f"[LINEAGE DEBUG] source_resolved={from_result.is_resolved} "
                f"source_fqn={from_result.table_fqn if from_result.is_resolved else None}"
            )
            logger.info(
                f"[LINEAGE DEBUG] current_resolved={to_result.is_resolved} "
                f"current_fqn={to_result.table_fqn if to_result.is_resolved else None}"
            )

            if not from_result.is_resolved or not to_result.is_resolved:
                logger.warning(
                    f"[LINEAGE] Could not resolve tables for asset {pipeline_details.name}: "
                    f"from={source_table} to={current_table}"
                )
                return

            from_ref = EntityReference(id=from_result.table_entity.id.root, type="table")
            to_ref = EntityReference(id=to_result.table_entity.id.root, type="table")
            pipeline_ref = EntityReference(id=pipeline_entity.id.root, type="pipeline")

            lineage_details = LineageDetails(
                pipeline=pipeline_ref,
                source=LineageSource.PipelineLineage,
            )

            logger.info(
                f"[LINEAGE] Emitting edges: "
                f"{from_result.table_fqn} -> {to_result.table_fqn} "
                f"via pipeline {pipeline_fqn}"
            )

            yield Either(
                right=AddLineageRequest(
                    edge=EntitiesEdge(
                        fromEntity=from_ref,
                        toEntity=to_ref,
                        lineageDetails=lineage_details,
                    )
                )
            )

            yield Either(
                right=AddLineageRequest(
                    edge=EntitiesEdge(
                        fromEntity=from_ref,
                        toEntity=pipeline_ref,
                        lineageDetails=lineage_details,
                    )
                )
            )

            yield Either(
                right=AddLineageRequest(
                    edge=EntitiesEdge(
                        fromEntity=pipeline_ref,
                        toEntity=to_ref,
                        lineageDetails=lineage_details,
                    )
                )
            )

        except Exception as exc:
            yield Either(
                left=StackTraceError(
                    name=pipeline_details.name,
                    error=f"Error extracting lineage from metadata: {exc}",
                    stackTrace=traceback.format_exc(),
                )
            )

    # ---------------------------
    # Asset listing (assets as pipelines)
    # ---------------------------

    def get_pipelines_list(self) -> Iterable[DagsterPipeline]:
        """
        List Dagster assets and emit them as DagsterPipeline objects for OM pipeline ingestion.
        """
        self._ensure_caches()
        try:
            repos = self.client.get_repositories()
            if not repos:
                raise WorkflowFatalError(
                    "Unable to get asset list: repositories query failed"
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
                    repository_name=repo_name, repository_location=repo_location
                )
                if not assets:
                    continue

                repo_key = self._repo_key()
                self._assets_by_repo[repo_key] = assets

                for a in assets:
                    self._asset_by_key[a.assetKey.to_string()] = a

                for a in assets:
                    asset_name = a.assetKey.to_string()
                    if filter_by_pipeline(
                        self.source_config.pipelineFilterPattern, asset_name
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
            raise WorkflowFatalError(f"Unable to get assets list: {exc}")

    def get_pipeline_name(self, pipeline_details: DagsterPipeline) -> str:
        return self._pipeline_name_from_asset(pipeline_details.name)

    def get_source_url(
        self, pipeline_name: str, task_name: Optional[str]
    ) -> Optional[SourceUrl]:
        try:
            url = (
                f"{clean_uri(self.service_connection.host)}/selection/all-assets/assets/"
                f"{pipeline_name.replace('.', '/')}"
            )
            return SourceUrl(url)
        except Exception:
            return None