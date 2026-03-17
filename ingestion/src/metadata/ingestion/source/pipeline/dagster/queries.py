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
GraphQL queries used during ingestion.

Key change:
- Avoid the heavy query that returns ALL repos + ALL pipelines in one payload.
- Fetch repositories lightly, then fetch pipelines per repository.
"""

# Lightweight repository listing (no pipelines)
DAGSTER_REPO_LIST_QUERY = """
query RepoList {
  repositoriesOrError {
    __typename
    ... on RepositoryConnection {
      nodes {
        id
        name
        location {
          id
          name
        }
      }
    }
    ... on PythonError {
      message
      stack
    }
  }
}
"""

# Targeted per-repository pipelines list
REPO_PIPELINES_QUERY = """
query RepoPipelines($repositorySelector: RepositorySelector!) {
  repositoryOrError(repositorySelector: $repositorySelector) {
    __typename
    ... on Repository {
      id
      name
      pipelines {
        id
        name
        description
      }
    }
    ... on PythonError {
      message
      stack
    }
  }
}
"""

# Existing queries (kept as-is)
GRAPHQL_RUNS_QUERY = """
query SidebarOpGraphsQuery($selector: PipelineSelector!, $handleID: String!) {
  pipelineOrError(params: $selector) {
    __typename
    ... on Pipeline {
      id
      name
      solidHandle(handleID: $handleID) {
        stepStats(limit: 100) {
          __typename
          ... on SolidStepStatsConnection {
            nodes {
              runId
              startTime
              endTime
              status
              __typename
            }
            __typename
          }
          ... on SolidStepStatusUnavailableError {
            __typename
          }
        }
        __typename
      }
      __typename
    }
  }
}
"""

TEST_QUERY_GRAPHQL = """
query Pipeline {
  pipelineRunsOrError(limit: 1) {
    __typename
    ... on PipelineRuns {
      results {
        assetSelection {
          path
        }
        runId
        status
      }
    }
  }
}
"""

GRAPHQL_QUERY_FOR_JOBS = """
query PipelineRuns($selector: GraphSelector!) {
  graphOrError(selector: $selector) {
    ... on Graph {
      id
      name
      description
      solidHandles {
        handleID
        solid {
          name
          inputs {
            dependsOn {
              solid {
                name
              }
            }
          }
        }
      }
    }
  }
}
"""

DAGSTER_ASSETS_QUERY = """
query AssetsQuery($repositorySelector: RepositorySelector!) {
  repositoryOrError(repositorySelector: $repositorySelector) {
    __typename
    ... on Repository {
      id
      name
      assetNodes {
        id
        assetKey {
          path
        }
        description
        computeKind
        opNames
        dependencies {
          asset {
            assetKey {
              path
            }
          }
        }
        metadataEntries {
          __typename
          label
          ... on TextMetadataEntry {
            text
          }
          ... on PathMetadataEntry {
            path
          }
          ... on JsonMetadataEntry {
            jsonString
          }
        }
        assetMaterializations(limit: 1) {
          runId
          timestamp
          metadataEntries {
            __typename
            label
            ... on TextMetadataEntry {
              text
            }
            ... on PathMetadataEntry {
              path
            }
            ... on JsonMetadataEntry {
              jsonString
            }
          }
        }
        jobs {
          name
          id
        }
      }
    }
  }
}
"""
