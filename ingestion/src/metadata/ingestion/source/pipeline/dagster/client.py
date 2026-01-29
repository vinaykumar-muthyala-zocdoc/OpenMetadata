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
Wrapper module of DagsterGraphQLClient client

Fixes:
- DagsterGraphQLClient._execute can return either {"data": {...}} or the inner data dict directly.
  We normalize to always parse correctly.
- Retry logic improved to handle Dagster Cloud transient issues where the client throws generic
  "Exception occured during execution of query" without status codes.
- Defensive token extraction and optional env override for container debugging.
"""

import os
import time
import traceback
from typing import Any, Dict, List, Optional

from dagster_graphql import DagsterGraphQLClient
from gql.transport.requests import RequestsHTTPTransport

from metadata.generated.schema.entity.services.connections.pipeline.dagsterConnection import (
    DagsterConnection,
)
from metadata.ingestion.source.pipeline.dagster.models import (
    AssetsQueryResponse,
    DagsterAssetNode,
    DagsterPipeline,
    GraphOrError,
    GraphOrErrorModel,
    Node,
    PipelineOrErrorModel,
)
from metadata.ingestion.source.pipeline.dagster.queries import (
    DAGSTER_ASSETS_QUERY,
    DAGSTER_REPO_LIST_QUERY,
    GRAPHQL_QUERY_FOR_JOBS,
    GRAPHQL_RUNS_QUERY,
    REPO_PIPELINES_QUERY,
)
from metadata.utils.helpers import clean_uri
from metadata.utils.logger import ometa_logger

logger = ometa_logger()


class DagsterClient:
    """
    Wrapper to DagsterGraphQLClient
    """

    # Retry policy
    _RETRY_COUNT = 5
    _RETRY_BACKOFF_SECONDS = 2.0  # exponential base backoff

    def __init__(self, config: DagsterConnection):
        url = clean_uri(config.host)

        # Extract token in a defensive way: SecretStr or str
        token_val: Optional[str] = None
        try:
            if config.token and hasattr(config.token, "get_secret_value"):
                token_val = config.token.get_secret_value()
            elif config.token:
                token_val = str(config.token)
        except Exception:
            token_val = None

        # Optional env override (useful for debugging inside container)
        token_val = token_val or os.environ.get("DAGSTER_TOKEN") or os.environ.get(
            "DAGSTER_CLOUD_TOKEN"
        )

        headers = {"Dagster-Cloud-Api-Token": token_val} if token_val else None
        logger.info(f"DagsterClient auth header set: {bool(token_val)}")

        self.client = DagsterGraphQLClient(
            url,
            transport=RequestsHTTPTransport(
                url=f"{url}/graphql",
                headers=headers,
                timeout=config.timeout,  # IMPORTANT: increase in OM config if needed (e.g. 120)
            ),
        )

    # --------------------
    # Internal helpers
    # --------------------

    @staticmethod
    def _looks_auth_error(msg: str) -> bool:
        m = (msg or "").lower()
        return any(x in m for x in ["401", "unauthorized", "403", "forbidden"])

    @staticmethod
    def _looks_transient(exc: Exception) -> bool:
        """
        Dagster Cloud can return transient HTML (503/nginx) or the dagster_graphql client can
        throw a generic 'Exception occured during execution of query' without showing status.
        Treat these as retryable.
        """
        msg = (str(exc) or "").lower()

        # Never retry auth errors
        if DagsterClient._looks_auth_error(msg):
            return False

        transient_markers = [
            "503",
            "service temporarily unavailable",
            "bad gateway",
            "gateway timeout",
            "timed out",
            "timeout",
            "connection reset",
            "connection aborted",
            "temporarily unavailable",
            "cloudfront",
            "nginx",
            "expecting value",  # json decode error on HTML
            "exception occured during execution of query",   # dagster_graphql generic
            "exception occurred during execution of query",  # spelling variant
        ]
        return any(m in msg for m in transient_markers)

    def _execute_with_retries(
        self, query: str, variables: Optional[Dict[str, Any]] = None
    ) -> Dict[str, Any]:
        last_exc: Optional[Exception] = None

        for attempt in range(1, self._RETRY_COUNT + 1):
            try:
                res = self.client._execute(  # pylint: disable=protected-access
                    query=query, variables=variables
                )
                return res

            except Exception as exc:
                last_exc = exc
                logger.debug(traceback.format_exc())

                msg = str(exc) or ""

                # Fail fast on auth errors
                if self._looks_auth_error(msg):
                    logger.error(f"Dagster GraphQL auth error (no retry): {exc}")
                    break

                # Retry transient OR unknown errors (Dagster client often hides root cause)
                if attempt < self._RETRY_COUNT:
                    sleep_s = self._RETRY_BACKOFF_SECONDS * (2 ** (attempt - 1))
                    transient = self._looks_transient(exc)
                    logger.warning(
                        f"Dagster GraphQL error (attempt {attempt}/{self._RETRY_COUNT}) "
                        f"{'(transient)' if transient else '(unknown)'}: {exc}. "
                        f"Retrying in {sleep_s:.1f}s"
                    )
                    time.sleep(sleep_s)
                    continue

                logger.error(
                    f"Dagster GraphQL execution failed after {attempt} attempts: {exc}"
                )
                break

        raise last_exc or RuntimeError("Dagster GraphQL execution failed")

    @staticmethod
    def _normalize_data_shape(result: Dict[str, Any]) -> Dict[str, Any]:
        """
        Normalize dagster_graphql output to always return the inner data dict.
        Some environments return {"data": {...}}; others return {...} directly.
        """
        if not isinstance(result, dict):
            return {}
        if "data" in result and isinstance(result["data"], dict):
            return result["data"]
        return result

    @staticmethod
    def _raise_if_graphql_errors(result: Dict[str, Any], context: str) -> None:
        if not isinstance(result, dict):
            return
        if result.get("errors"):
            raise RuntimeError(
                f"Dagster GraphQL errors during {context}: {result['errors']}"
            )

    # --------------------
    # Repo list + per-repo pipelines (anti-503 approach)
    # --------------------

    def get_repositories(self) -> Optional[List[Node]]:
        """
        Lightweight repository list (no pipelines).
        """
        try:
            result = self._execute_with_retries(DAGSTER_REPO_LIST_QUERY, variables=None)
            self._raise_if_graphql_errors(result, "repository listing")

            data = self._normalize_data_shape(result)
            repos_or_error = data.get("repositoriesOrError")

            if not repos_or_error:
                logger.error(
                    f"Dagster repository listing returned no repositoriesOrError. Raw: {str(data)[:800]}"
                )
                return None

            typename = repos_or_error.get("__typename")
            if typename != "RepositoryConnection":
                msg = repos_or_error.get("message") or "Unknown error"
                logger.error(f"repositoriesOrError typename={typename}. message={msg}")
                return None

            nodes = repos_or_error.get("nodes") or []
            parsed: List[Node] = []
            for n in nodes:
                try:
                    parsed.append(Node.model_validate(n))
                except Exception as exc:
                    logger.debug(f"Failed parsing repo node: {exc}. Raw: {n}")
            return parsed

        except Exception as exc:
            logger.debug(traceback.format_exc())
            logger.error(f"Unable to get dagster repositories: {exc}")
            return None

    def get_pipelines_for_repo(
        self, repository_name: str, repository_location: str
    ) -> Optional[List[DagsterPipeline]]:
        """
        Get pipelines for a single repository. Smaller payload, less likely to 503.
        """
        variables = {
            "repositorySelector": {
                "repositoryName": repository_name,
                "repositoryLocationName": repository_location,
            }
        }

        try:
            result = self._execute_with_retries(REPO_PIPELINES_QUERY, variables=variables)
            self._raise_if_graphql_errors(
                result, f"pipelines for {repository_name}@{repository_location}"
            )

            data = self._normalize_data_shape(result)
            repo_or_error = data.get("repositoryOrError")

            if not repo_or_error:
                logger.error(
                    f"repositoryOrError missing for {repository_name}@{repository_location}. Raw: {str(data)[:800]}"
                )
                return None

            typename = repo_or_error.get("__typename")
            if typename != "Repository":
                msg = repo_or_error.get("message") or "Unknown repositoryOrError"
                logger.warning(
                    f"repositoryOrError typename={typename} for {repository_name}@{repository_location}. message={msg}"
                )
                return None

            pipelines = repo_or_error.get("pipelines") or []
            parsed: List[DagsterPipeline] = []
            for p in pipelines:
                try:
                    parsed.append(DagsterPipeline.model_validate(p))
                except Exception as exc:
                    logger.debug(f"Failed parsing pipeline: {exc}. Raw: {p}")
            return parsed

        except Exception as exc:
            logger.debug(traceback.format_exc())
            logger.error(
                f"Unable to get pipelines for {repository_name}@{repository_location}: {exc}"
            )
            return None

    # --------------------
    # Existing methods (kept)
    # --------------------

    def get_task_runs(
        self,
        job_id: str,
        pipeline_name: str,
        repository_name: str,
        repository_location: str,
    ) -> Optional[DagsterPipeline]:
        """
        Get all the runs details
        """
        try:
            parameters = {
                "handleID": job_id,
                "selector": {
                    "pipelineName": pipeline_name,
                    "repositoryName": repository_name,
                    "repositoryLocationName": repository_location,
                },
            }
            runs = self._execute_with_retries(query=GRAPHQL_RUNS_QUERY, variables=parameters)
            runs = PipelineOrErrorModel.model_validate(runs)
            return runs.pipelineOrError
        except Exception as err:
            logger.debug(traceback.format_exc())
            logger.error(
                f"Error while getting runs for {job_id} - {pipeline_name} - {err}"
            )
        return None

    def get_jobs(
        self, pipeline_name: str, repository_name: str, repository_location: str
    ) -> Optional[GraphOrError]:
        """
        Get all the jobs for a pipeline
        """
        try:
            parameters = {
                "selector": {
                    "graphName": pipeline_name,
                    "repositoryName": repository_name,
                    "repositoryLocationName": repository_location,
                }
            }
            jobs = self._execute_with_retries(query=GRAPHQL_QUERY_FOR_JOBS, variables=parameters)
            jobs = GraphOrErrorModel.model_validate(jobs)
            return jobs.graphOrError
        except Exception as err:
            logger.debug(traceback.format_exc())
            logger.error(f"Error while getting jobs {pipeline_name} - {err}")
        return None

    def get_assets(
        self, repository_name: str, repository_location: str
    ) -> Optional[List[DagsterAssetNode]]:
        """
        Retrieve all assets from a repository with their dependencies.
        """
        try:
            parameters = {
                "repositorySelector": {
                    "repositoryName": repository_name,
                    "repositoryLocationName": repository_location,
                }
            }
            result = self._execute_with_retries(query=DAGSTER_ASSETS_QUERY, variables=parameters)
            response = AssetsQueryResponse.model_validate(result)

            if response.repositoryOrError.typename == "Repository":
                return response.repositoryOrError.assetNodes

            logger.warning(
                f"Failed to fetch assets: {response.repositoryOrError.typename}"
            )
            return None

        except Exception as exc:
            logger.debug(traceback.format_exc())
            logger.error(f"Error fetching assets: {exc}")
            return None
