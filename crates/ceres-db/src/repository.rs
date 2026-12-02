//! Dataset repository for PostgreSQL with pgvector support.

use ceres_core::error::AppError;
use ceres_core::models::{DatabaseStats, Dataset, NewDataset, SearchResult};
use ceres_core::sync::{SyncMode, SyncStatus};
use chrono::{DateTime, Utc};
use futures::StreamExt;
use futures::stream::BoxStream;
use pgvector::Vector;
use sqlx::types::Json;
use sqlx::{PgPool, Pool, Postgres};
use std::collections::HashMap;
use uuid::Uuid;

/// Column list for SELECT queries. Must remain a const literal to ensure SQL safety
/// since format!() bypasses sqlx compile-time validation.
const DATASET_COLUMNS: &str = "id, original_id, source_portal, url, title, description, record_kind, embedding, metadata, first_seen_at, last_updated_at, content_hash, is_stale";

// Static queries for list_all_stream to avoid lifetime issues with BoxStream
const LIST_ALL_QUERY: &str = "SELECT id, original_id, source_portal, url, title, description, record_kind, embedding, metadata, first_seen_at, last_updated_at, content_hash, is_stale FROM datasets ORDER BY last_updated_at DESC";
const LIST_ALL_LIMIT_QUERY: &str = "SELECT id, original_id, source_portal, url, title, description, record_kind, embedding, metadata, first_seen_at, last_updated_at, content_hash, is_stale FROM datasets ORDER BY last_updated_at DESC LIMIT $1";
const LIST_ALL_PORTAL_QUERY: &str = "SELECT id, original_id, source_portal, url, title, description, record_kind, embedding, metadata, first_seen_at, last_updated_at, content_hash, is_stale FROM datasets WHERE source_portal = $1 ORDER BY last_updated_at DESC";
const LIST_ALL_PORTAL_LIMIT_QUERY: &str = "SELECT id, original_id, source_portal, url, title, description, record_kind, embedding, metadata, first_seen_at, last_updated_at, content_hash, is_stale FROM datasets WHERE source_portal = $1 ORDER BY last_updated_at DESC LIMIT $2";

/// Repository for dataset persistence in PostgreSQL with pgvector.
///
/// # Examples
///
/// ```no_run
/// use sqlx::postgres::PgPoolOptions;
/// use ceres_db::DatasetRepository;
///
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let pool = PgPoolOptions::new()
///     .max_connections(5)
///     .connect("postgresql://localhost/ceres")
///     .await?;
///
/// let repo = DatasetRepository::new(pool);
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct DatasetRepository {
    pool: Pool<Postgres>,
}

impl DatasetRepository {
    pub fn new(pool: PgPool) -> Self {
        Self { pool }
    }

    /// Inserts or updates a dataset. Returns the UUID of the affected row.
    ///
    /// TODO(robustness): Return UpsertOutcome to distinguish insert vs update
    /// Currently returns only UUID without indicating operation type.
    /// Consider: `pub enum UpsertOutcome { Created(Uuid), Updated(Uuid) }`
    /// This enables accurate progress reporting in sync statistics.
    pub async fn upsert(&self, new_data: &NewDataset) -> Result<Uuid, AppError> {
        let embedding_vector = new_data.embedding.as_ref().map(|v| Vector::from(v.clone()));

        let rec: (Uuid,) = sqlx::query_as(
            r#"
            INSERT INTO datasets (
                original_id,
                source_portal,
                url,
                title,
                description,
                record_kind,
                embedding,
                metadata,
                content_hash,
                last_updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, NOW())
            ON CONFLICT (source_portal, original_id)
            DO UPDATE SET
                title = EXCLUDED.title,
                description = EXCLUDED.description,
                record_kind = EXCLUDED.record_kind,
                url = EXCLUDED.url,
                embedding = COALESCE(EXCLUDED.embedding, datasets.embedding),
                metadata = EXCLUDED.metadata,
                content_hash = EXCLUDED.content_hash,
                last_updated_at = NOW(),
                is_stale = FALSE
            RETURNING id
            "#,
        )
        .bind(&new_data.original_id)
        .bind(&new_data.source_portal)
        .bind(&new_data.url)
        .bind(&new_data.title)
        .bind(&new_data.description)
        .bind(new_data.record_kind.as_str())
        .bind(embedding_vector)
        .bind(serde_json::to_value(&new_data.metadata)?)
        .bind(&new_data.content_hash)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| AppError::DatabaseError(e.to_string()))?;

        Ok(rec.0)
    }

    /// Batch upserts multiple datasets in a single SQL statement using UNNEST.
    ///
    /// This is significantly faster than individual upserts because it:
    /// - Reduces round-trips to the database from N to 1
    /// - Amortizes HNSW index update cost across the batch
    ///
    /// Returns the UUIDs of all affected rows.
    pub async fn batch_upsert(&self, datasets: &[NewDataset]) -> Result<Vec<Uuid>, AppError> {
        if datasets.is_empty() {
            return Ok(vec![]);
        }

        // For single items, fall back to regular upsert to avoid UNNEST overhead
        if datasets.len() == 1 {
            let id = self.upsert(&datasets[0]).await?;
            return Ok(vec![id]);
        }

        let mut original_ids: Vec<String> = Vec::with_capacity(datasets.len());
        let mut source_portals: Vec<String> = Vec::with_capacity(datasets.len());
        let mut urls: Vec<String> = Vec::with_capacity(datasets.len());
        let mut titles: Vec<String> = Vec::with_capacity(datasets.len());
        let mut descriptions: Vec<Option<String>> = Vec::with_capacity(datasets.len());
        let mut record_kinds: Vec<&str> = Vec::with_capacity(datasets.len());
        let mut embeddings: Vec<Option<Vector>> = Vec::with_capacity(datasets.len());
        let mut metadatas: Vec<serde_json::Value> = Vec::with_capacity(datasets.len());
        let mut content_hashes: Vec<String> = Vec::with_capacity(datasets.len());

        for d in datasets {
            original_ids.push(d.original_id.clone());
            source_portals.push(d.source_portal.clone());
            urls.push(d.url.clone());
            titles.push(d.title.clone());
            descriptions.push(d.description.clone());
            record_kinds.push(d.record_kind.as_str());
            embeddings.push(d.embedding.as_ref().map(|v| Vector::from(v.clone())));
            metadatas.push(d.metadata.clone());
            content_hashes.push(d.content_hash.clone());
        }

        let rows: Vec<(Uuid,)> = sqlx::query_as(
            r#"
            INSERT INTO datasets (
                original_id,
                source_portal,
                url,
                title,
                description,
                record_kind,
                embedding,
                metadata,
                content_hash,
                last_updated_at
            )
            SELECT * FROM UNNEST(
                $1::varchar[],
                $2::varchar[],
                $3::varchar[],
                $4::text[],
                $5::text[],
                $6::varchar[],
                $7::vector[],
                $8::jsonb[],
                $9::varchar[],
                (SELECT array_agg(NOW()) FROM generate_series(1, $10))::timestamptz[]
            )
            ON CONFLICT (source_portal, original_id)
            DO UPDATE SET
                title = EXCLUDED.title,
                description = EXCLUDED.description,
                record_kind = EXCLUDED.record_kind,
                url = EXCLUDED.url,
                embedding = COALESCE(EXCLUDED.embedding, datasets.embedding),
                metadata = EXCLUDED.metadata,
                content_hash = EXCLUDED.content_hash,
                last_updated_at = NOW(),
                is_stale = FALSE
            RETURNING id
            "#,
        )
        .bind(&original_ids)
        .bind(&source_portals)
        .bind(&urls)
        .bind(&titles)
        .bind(&descriptions)
        .bind(&record_kinds)
        .bind(&embeddings)
        .bind(&metadatas)
        .bind(&content_hashes)
        .bind(datasets.len() as i32)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| AppError::DatabaseError(e.to_string()))?;

        Ok(rows.into_iter().map(|r| r.0).collect())
    }

    /// Returns a map of original_id → content_hash for all datasets from a portal.
    ///
    /// TODO(performance): Optimize for large portals (100k+ datasets)
    /// Currently loads entire HashMap into memory. Consider:
    /// (1) Streaming hash comparison during sync, or
    /// (2) Database-side hash check with WHERE clause, or
    /// (3) Bloom filter for approximate membership testing
    pub async fn get_hashes_for_portal(
        &self,
        portal_url: &str,
    ) -> Result<HashMap<String, Option<String>>, AppError> {
        let rows: Vec<HashRow> = sqlx::query_as(
            r#"
            SELECT original_id, content_hash
            FROM datasets
            WHERE source_portal = $1
            "#,
        )
        .bind(portal_url)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| AppError::DatabaseError(e.to_string()))?;

        let hash_map: HashMap<String, Option<String>> = rows
            .into_iter()
            .map(|row| (row.original_id, row.content_hash))
            .collect();

        Ok(hash_map)
    }

    /// Counts the datasets of a portal that are not marked stale.
    pub async fn count_live_datasets(&self, portal_url: &str) -> Result<usize, AppError> {
        let (count,): (i64,) = sqlx::query_as(
            "SELECT COUNT(*) FROM datasets WHERE source_portal = $1 AND NOT is_stale",
        )
        .bind(portal_url)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| AppError::DatabaseError(e.to_string()))?;
        usize::try_from(count).map_err(|e| AppError::DatabaseError(e.to_string()))
    }

    /// Updates only the timestamp for unchanged datasets. Returns true if a row was updated.
    pub async fn update_timestamp_only(
        &self,
        portal_url: &str,
        original_id: &str,
    ) -> Result<bool, AppError> {
        let result = sqlx::query(
            r#"
            UPDATE datasets
            SET last_updated_at = NOW()
            WHERE source_portal = $1 AND original_id = $2
            "#,
        )
        .bind(portal_url)
        .bind(original_id)
        .execute(&self.pool)
        .await
        .map_err(|e| AppError::DatabaseError(e.to_string()))?;

        Ok(result.rows_affected() > 0)
    }

    /// Batch updates timestamps for multiple unchanged datasets.
    ///
    /// Uses a single query — PostgreSQL handles `ANY($2::text[])` efficiently
    /// even for 100k+ element arrays via the unique index on `(source_portal, original_id)`.
    pub async fn batch_update_timestamps(
        &self,
        portal_url: &str,
        original_ids: &[String],
    ) -> Result<u64, AppError> {
        if original_ids.is_empty() {
            return Ok(0);
        }

        let result = sqlx::query(
            r#"
            UPDATE datasets
            SET last_updated_at = NOW(),
                is_stale = FALSE
            WHERE source_portal = $1 AND original_id = ANY($2)
            "#,
        )
        .bind(portal_url)
        .bind(original_ids)
        .execute(&self.pool)
        .await
        .map_err(|e| AppError::DatabaseError(e.to_string()))?;

        Ok(result.rows_affected())
    }

    /// Marks datasets as stale if they were not seen during the latest full sync.
    ///
    /// Any dataset whose `last_updated_at` is older than `sync_start` was not present
    /// in the portal's response, indicating it has been removed or renamed.
    pub async fn mark_stale_datasets(
        &self,
        portal_url: &str,
        sync_start: DateTime<Utc>,
    ) -> Result<u64, AppError> {
        let result = sqlx::query(
            r#"
            UPDATE datasets
            SET is_stale = TRUE
            WHERE source_portal = $1
              AND last_updated_at < $2
              AND is_stale = FALSE
            "#,
        )
        .bind(portal_url)
        .bind(sync_start)
        .execute(&self.pool)
        .await
        .map_err(|e| AppError::DatabaseError(e.to_string()))?;

        Ok(result.rows_affected())
    }

    /// Marks unseen datasets as stale and restores seen datasets that were stale.
    ///
    /// This is much faster than the timestamp-based approach because it avoids
    /// updating every unchanged row. Uses a CTE with UNNEST for efficient
    /// hash-based exclusion in PostgreSQL. Existing fresh datasets are not
    /// otherwise updated, so unchanged metadata keeps its original timestamp.
    pub async fn mark_stale_by_exclusion(
        &self,
        portal_url: &str,
        seen_ids: &[String],
    ) -> Result<u64, AppError> {
        if seen_ids.is_empty() {
            let result = sqlx::query(
                r#"
                UPDATE datasets
                SET is_stale = TRUE
                WHERE source_portal = $1
                  AND is_stale = FALSE
                "#,
            )
            .bind(portal_url)
            .execute(&self.pool)
            .await
            .map_err(|e| AppError::DatabaseError(e.to_string()))?;

            return Ok(result.rows_affected());
        }

        let stale_count: (i64,) = sqlx::query_as(
            r#"
            WITH seen AS (
                SELECT UNNEST($2::text[]) AS original_id
            ),
            revived AS (
                UPDATE datasets d
                SET is_stale = FALSE
                WHERE d.source_portal = $1
                  AND d.is_stale = TRUE
                  AND EXISTS (
                      SELECT 1 FROM seen s WHERE s.original_id = d.original_id
                  )
            ),
            marked AS (
                UPDATE datasets d
                SET is_stale = TRUE
                WHERE d.source_portal = $1
                  AND d.is_stale = FALSE
                  AND NOT EXISTS (
                      SELECT 1 FROM seen s WHERE s.original_id = d.original_id
                  )
                RETURNING 1
            )
            SELECT COUNT(*)::bigint FROM marked
            "#,
        )
        .bind(portal_url)
        .bind(seen_ids)
        .fetch_one(&self.pool)
        .await
        .map_err(|e| AppError::DatabaseError(e.to_string()))?;

        Ok(stale_count.0 as u64)
    }

    /// Retrieves a dataset by UUID.
    pub async fn get(&self, id: Uuid) -> Result<Option<Dataset>, AppError> {
        let query = format!("SELECT {} FROM datasets WHERE id = $1", DATASET_COLUMNS);
        let result = sqlx::query_as::<_, DatasetRow>(&query)
            .bind(id)
            .fetch_optional(&self.pool)
            .await
            .map_err(|e| AppError::DatabaseError(e.to_string()))?;

        Ok(result.map(Dataset::from))
    }

    /// Semantic search using cosine similarity. Returns results ordered by similarity.
    ///
    /// HNSW tuning: the query runs inside a transaction so we can apply `SET LOCAL`
    /// session GUCs that only affect this search:
    /// - `hnsw.ef_search` (default 40, override via `CERES_HNSW_EF_SEARCH`) trades
    ///   recall against latency — higher means better recall, slower queries.
    /// - `hnsw.iterative_scan = relaxed_order` lets pgvector (>= 0.8) keep scanning the
    ///   index when the `NOT is_stale` filter discards rows post-retrieval, so we still
    ///   return up to `limit` results instead of fewer.
    pub async fn search(
        &self,
        query_vector: Vec<f32>,
        limit: usize,
    ) -> Result<Vec<SearchResult>, AppError> {
        let pg_vector = Vector::from(query_vector);
        let ef_search: i32 = std::env::var("CERES_HNSW_EF_SEARCH")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(40);

        let query = format!(
            "SELECT {}, 1 - (embedding <=> $1) as similarity_score FROM datasets WHERE embedding IS NOT NULL AND NOT is_stale AND record_kind IN ('dataset', 'series') ORDER BY embedding <=> $1 LIMIT $2",
            DATASET_COLUMNS
        );

        let mut tx = self
            .pool
            .begin()
            .await
            .map_err(|e| AppError::DatabaseError(e.to_string()))?;

        // SET LOCAL applies only for the duration of this transaction. ef_search must be
        // set with a literal (GUCs can't be parameterized), so it is clamped to a sane
        // range to keep the interpolation injection-safe.
        let ef_search = ef_search.clamp(1, 1000);
        sqlx::query(&format!("SET LOCAL hnsw.ef_search = {ef_search}"))
            .execute(&mut *tx)
            .await
            .map_err(|e| AppError::DatabaseError(e.to_string()))?;
        sqlx::query("SET LOCAL hnsw.iterative_scan = relaxed_order")
            .execute(&mut *tx)
            .await
            .map_err(|e| AppError::DatabaseError(e.to_string()))?;

        let results = sqlx::query_as::<_, SearchResultRow>(&query)
            .bind(pg_vector)
            .bind(limit as i64)
            .fetch_all(&mut *tx)
            .await
            .map_err(|e| AppError::DatabaseError(e.to_string()))?;

        tx.commit()
            .await
            .map_err(|e| AppError::DatabaseError(e.to_string()))?;

        Ok(results
            .into_iter()
            .map(|row| SearchResult {
                dataset: Dataset {
                    id: row.id,
                    original_id: row.original_id,
                    source_portal: row.source_portal,
                    url: row.url,
                    title: row.title,
                    description: row.description,
                    record_kind: row.record_kind.parse().unwrap_or_default(),
                    embedding: row.embedding.map(|v| v.to_vec()),
                    metadata: row.metadata.0,
                    first_seen_at: row.first_seen_at,
                    last_updated_at: row.last_updated_at,
                    content_hash: row.content_hash,
                    is_stale: row.is_stale,
                },
                similarity_score: row.similarity_score as f32,
            })
            .collect())
    }

    /// Lists datasets with optional portal filter and limit.
    ///
    /// For memory-efficient exports of large datasets, use [`Self::list_all_stream`] instead.
    ///
    /// TODO(config): Make default limit configurable via DEFAULT_EXPORT_LIMIT env var
    /// Currently hardcoded to 10000.
    pub async fn list_all(
        &self,
        portal_filter: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<Dataset>, AppError> {
        // TODO(config): Read default from DEFAULT_EXPORT_LIMIT env var
        let limit_val = limit.unwrap_or(10000) as i64;

        let rows = if let Some(portal) = portal_filter {
            let query = format!(
                "SELECT {} FROM datasets WHERE source_portal = $1 ORDER BY last_updated_at DESC LIMIT $2",
                DATASET_COLUMNS
            );
            sqlx::query_as::<_, DatasetRow>(&query)
                .bind(portal)
                .bind(limit_val)
                .fetch_all(&self.pool)
                .await
                .map_err(|e| AppError::DatabaseError(e.to_string()))?
        } else {
            let query = format!(
                "SELECT {} FROM datasets ORDER BY last_updated_at DESC LIMIT $1",
                DATASET_COLUMNS
            );
            sqlx::query_as::<_, DatasetRow>(&query)
                .bind(limit_val)
                .fetch_all(&self.pool)
                .await
                .map_err(|e| AppError::DatabaseError(e.to_string()))?
        };

        Ok(rows.into_iter().map(Dataset::from).collect())
    }

    /// Lists datasets as a stream with optional portal filter.
    ///
    /// Unlike [`Self::list_all`], this method streams results directly from the database
    /// without loading everything into memory. Suitable for large exports.
    ///
    /// # Arguments
    ///
    /// * `portal_filter` - Optional portal URL to filter by
    /// * `limit` - Optional maximum number of records (no default limit for streaming)
    pub fn list_all_stream<'a>(
        &'a self,
        portal_filter: Option<&'a str>,
        limit: Option<usize>,
    ) -> BoxStream<'a, Result<Dataset, AppError>> {
        match (portal_filter, limit) {
            (Some(portal), Some(lim)) => Box::pin(
                sqlx::query_as::<_, DatasetRow>(LIST_ALL_PORTAL_LIMIT_QUERY)
                    .bind(portal)
                    .bind(lim as i64)
                    .fetch(&self.pool)
                    .map(|r| {
                        r.map_err(|e| AppError::DatabaseError(e.to_string()))
                            .map(Dataset::from)
                    }),
            ),
            (Some(portal), None) => Box::pin(
                sqlx::query_as::<_, DatasetRow>(LIST_ALL_PORTAL_QUERY)
                    .bind(portal)
                    .fetch(&self.pool)
                    .map(|r| {
                        r.map_err(|e| AppError::DatabaseError(e.to_string()))
                            .map(Dataset::from)
                    }),
            ),
            (None, Some(lim)) => Box::pin(
                sqlx::query_as::<_, DatasetRow>(LIST_ALL_LIMIT_QUERY)
                    .bind(lim as i64)
                    .fetch(&self.pool)
                    .map(|r| {
                        r.map_err(|e| AppError::DatabaseError(e.to_string()))
                            .map(Dataset::from)
                    }),
            ),
            (None, None) => Box::pin(
                sqlx::query_as::<_, DatasetRow>(LIST_ALL_QUERY)
                    .fetch(&self.pool)
                    .map(|r| {
                        r.map_err(|e| AppError::DatabaseError(e.to_string()))
                            .map(Dataset::from)
                    }),
            ),
        }
    }

    // =========================================================================
    // Portal Sync Status Methods (for incremental harvesting)
    // =========================================================================

    /// Retrieves the sync status for a portal.
    /// Returns None if this portal has never been synced.
    pub async fn get_sync_status(
        &self,
        portal_url: &str,
    ) -> Result<Option<PortalSyncStatus>, AppError> {
        let result = sqlx::query_as::<_, PortalSyncStatus>(
            r#"
            SELECT portal_url, last_successful_sync, last_sync_mode, sync_status, datasets_synced, created_at, updated_at
            FROM portal_sync_status
            WHERE portal_url = $1
            "#,
        )
        .bind(portal_url)
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| AppError::DatabaseError(e.to_string()))?;

        Ok(result)
    }

    /// Fetches sync status for many portals in a single query.
    ///
    /// Avoids the N+1 round-trips of calling [`Self::get_sync_status`] per portal
    /// (e.g. in the `list_portals` handler). Returns a map keyed by portal URL;
    /// portals with no recorded status are simply absent from the map.
    pub async fn get_sync_status_batch(
        &self,
        portal_urls: &[&str],
    ) -> Result<HashMap<String, PortalSyncStatus>, AppError> {
        if portal_urls.is_empty() {
            return Ok(HashMap::new());
        }

        let urls: Vec<String> = portal_urls.iter().map(|u| u.to_string()).collect();
        let rows = sqlx::query_as::<_, PortalSyncStatus>(
            r#"
            SELECT portal_url, last_successful_sync, last_sync_mode, sync_status, datasets_synced, created_at, updated_at
            FROM portal_sync_status
            WHERE portal_url = ANY($1)
            "#,
        )
        .bind(&urls)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| AppError::DatabaseError(e.to_string()))?;

        Ok(rows
            .into_iter()
            .map(|s| (s.portal_url.clone(), s))
            .collect())
    }

    /// Updates or inserts the sync status for a portal.
    ///
    /// The `sync_status` parameter indicates the outcome: "completed", "partial",
    /// or "cancelled".
    /// Only updates `last_successful_sync` when status is "completed", preserving
    /// the last successful sync time for incremental harvesting after cancellations.
    pub async fn upsert_sync_status(
        &self,
        portal_url: &str,
        last_sync: DateTime<Utc>,
        sync_mode: &str,
        sync_status: &str,
        datasets_synced: i32,
    ) -> Result<(), AppError> {
        sqlx::query(
            r#"
            INSERT INTO portal_sync_status (portal_url, last_successful_sync, last_sync_mode, sync_status, datasets_synced, updated_at)
            VALUES (
                $1,
                CASE WHEN $4 = 'completed' THEN $2 ELSE NULL END,
                $3,
                $4,
                $5,
                NOW()
            )
            ON CONFLICT (portal_url)
            DO UPDATE SET
                last_successful_sync = CASE
                    WHEN EXCLUDED.sync_status = 'completed' THEN $2
                    ELSE portal_sync_status.last_successful_sync
                END,
                last_sync_mode = EXCLUDED.last_sync_mode,
                sync_status = EXCLUDED.sync_status,
                datasets_synced = EXCLUDED.datasets_synced,
                updated_at = NOW()
            "#,
        )
        .bind(portal_url)
        .bind(last_sync)
        .bind(sync_mode)
        .bind(sync_status)
        .bind(datasets_synced)
        .execute(&self.pool)
        .await
        .map_err(|e| AppError::DatabaseError(e.to_string()))?;

        Ok(())
    }

    /// Checks database connectivity by executing a simple query.
    pub async fn health_check(&self) -> Result<(), AppError> {
        sqlx::query("SELECT 1")
            .execute(&self.pool)
            .await
            .map_err(|e| AppError::DatabaseError(e.to_string()))?;
        Ok(())
    }

    // =========================================================================
    // Embedding Configuration Methods
    // =========================================================================

    /// Retrieves the current embedding provider configuration from the database.
    ///
    /// Returns None if no configuration exists (fresh database).
    pub async fn get_embedding_config(&self) -> Result<Option<EmbeddingConfigRow>, AppError> {
        let result = sqlx::query_as::<_, EmbeddingConfigRow>(
            r#"
            SELECT provider_name, model_name, dimension
            FROM embedding_config
            WHERE id = 1
            "#,
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(|e| AppError::DatabaseError(e.to_string()))?;

        Ok(result)
    }

    /// Validates that the embedding provider's dimension matches the database configuration.
    ///
    /// This should be called at startup to fail fast if there's a mismatch.
    /// Returns Ok(()) if dimensions match or if no config exists (first run).
    ///
    /// # Arguments
    ///
    /// * `provider_dimension` - The dimension from the embedding provider
    ///
    /// # Errors
    ///
    /// Returns `AppError::ConfigError` if dimensions don't match.
    pub async fn validate_embedding_dimension(
        &self,
        provider_dimension: usize,
    ) -> Result<(), AppError> {
        if let Some(config) = self.get_embedding_config().await?
            && config.dimension as usize != provider_dimension
        {
            return Err(AppError::ConfigError(format!(
                "Embedding dimension mismatch: database configured for {} dimensions ({}), \
                 but provider generates {} dimensions. \
                 To switch providers, clear existing embeddings and update the embedding_config table.",
                config.dimension, config.provider_name, provider_dimension
            )));
        }
        Ok(())
    }

    /// Updates the embedding provider configuration in the database.
    ///
    /// WARNING: This should only be called after clearing existing embeddings
    /// and altering the vector column dimension.
    pub async fn update_embedding_config(
        &self,
        provider_name: &str,
        model_name: &str,
        dimension: usize,
    ) -> Result<(), AppError> {
        sqlx::query(
            r#"
            INSERT INTO embedding_config (id, provider_name, model_name, dimension, updated_at)
            VALUES (1, $1, $2, $3, NOW())
            ON CONFLICT (id) DO UPDATE SET
                provider_name = EXCLUDED.provider_name,
                model_name = EXCLUDED.model_name,
                dimension = EXCLUDED.dimension,
                updated_at = NOW()
            "#,
        )
        .bind(provider_name)
        .bind(model_name)
        .bind(dimension as i32)
        .execute(&self.pool)
        .await
        .map_err(|e| AppError::DatabaseError(e.to_string()))?;

        Ok(())
    }

    /// Lists datasets that have no embedding vector (`embedding IS NULL`).
    ///
    /// Used by the embedding service to find datasets needing embedding.
    /// Results are ordered by `last_updated_at DESC` so the most recently
    /// harvested datasets are embedded first.
    pub async fn list_pending_embeddings(
        &self,
        portal_filter: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<Dataset>, AppError> {
        let rows = if let Some(portal) = portal_filter {
            if let Some(lim) = limit {
                let query = format!(
                    "SELECT {} FROM datasets WHERE embedding IS NULL AND NOT is_stale AND record_kind IN ('dataset', 'series') AND TRIM(CONCAT(title, ' ', COALESCE(description, ''))) != '' AND source_portal = $1 ORDER BY last_updated_at DESC LIMIT $2",
                    DATASET_COLUMNS
                );
                sqlx::query_as::<_, DatasetRow>(&query)
                    .bind(portal)
                    .bind(lim as i64)
                    .fetch_all(&self.pool)
                    .await
            } else {
                let query = format!(
                    "SELECT {} FROM datasets WHERE embedding IS NULL AND NOT is_stale AND record_kind IN ('dataset', 'series') AND TRIM(CONCAT(title, ' ', COALESCE(description, ''))) != '' AND source_portal = $1 ORDER BY last_updated_at DESC",
                    DATASET_COLUMNS
                );
                sqlx::query_as::<_, DatasetRow>(&query)
                    .bind(portal)
                    .fetch_all(&self.pool)
                    .await
            }
        } else if let Some(lim) = limit {
            let query = format!(
                "SELECT {} FROM datasets WHERE embedding IS NULL AND NOT is_stale AND record_kind IN ('dataset', 'series') AND TRIM(CONCAT(title, ' ', COALESCE(description, ''))) != '' ORDER BY last_updated_at DESC LIMIT $1",
                DATASET_COLUMNS
            );
            sqlx::query_as::<_, DatasetRow>(&query)
                .bind(lim as i64)
                .fetch_all(&self.pool)
                .await
        } else {
            let query = format!(
                "SELECT {} FROM datasets WHERE embedding IS NULL AND NOT is_stale AND record_kind IN ('dataset', 'series') AND TRIM(CONCAT(title, ' ', COALESCE(description, ''))) != '' ORDER BY last_updated_at DESC",
                DATASET_COLUMNS
            );
            sqlx::query_as::<_, DatasetRow>(&query)
                .fetch_all(&self.pool)
                .await
        }
        .map_err(|e| AppError::DatabaseError(e.to_string()))?;

        Ok(rows.into_iter().map(Dataset::from).collect())
    }

    /// Counts datasets with `embedding IS NULL`.
    ///
    /// Used for progress reporting in the embedding service.
    pub async fn count_pending_embeddings(
        &self,
        portal_filter: Option<&str>,
    ) -> Result<i64, AppError> {
        let row: (i64,) = if let Some(portal) = portal_filter {
            sqlx::query_as(
                "SELECT COUNT(*) FROM datasets WHERE embedding IS NULL AND NOT is_stale AND TRIM(CONCAT(title, ' ', COALESCE(description, ''))) != '' AND source_portal = $1",
            )
            .bind(portal)
            .fetch_one(&self.pool)
            .await
        } else {
            sqlx::query_as("SELECT COUNT(*) FROM datasets WHERE embedding IS NULL AND NOT is_stale AND TRIM(CONCAT(title, ' ', COALESCE(description, ''))) != ''")
                .fetch_one(&self.pool)
                .await
        }
        .map_err(|e| AppError::DatabaseError(e.to_string()))?;

        Ok(row.0)
    }

    /// Returns aggregated database statistics.
    pub async fn get_stats(&self) -> Result<DatabaseStats, AppError> {
        let row: StatsRow = sqlx::query_as(
            r#"
            SELECT
                COUNT(*) as total,
                COUNT(embedding) as with_embeddings,
                COUNT(DISTINCT source_portal) as portals,
                MAX(last_updated_at) as last_update,
                COUNT(*) FILTER (WHERE is_stale) as stale
            FROM datasets
            "#,
        )
        .fetch_one(&self.pool)
        .await
        .map_err(|e| AppError::DatabaseError(e.to_string()))?;

        Ok(DatabaseStats {
            total_datasets: row.total.unwrap_or(0),
            datasets_with_embeddings: row.with_embeddings.unwrap_or(0),
            total_portals: row.portals.unwrap_or(0),
            last_update: row.last_update,
            stale_datasets: row.stale.unwrap_or(0),
        })
    }

    /// Returns lowercased titles that appear across multiple *distinct* portals.
    ///
    /// Heuristic cross-portal duplicate signal for Parquet exports (not canonical
    /// deduplication). `aliases` maps normalized alias/mirror base URLs to their
    /// canonical portal URL; each alias is folded onto its canonical before the
    /// distinct-portal count, so a mirror is not counted as an independent source.
    pub async fn get_cross_portal_duplicate_titles(
        &self,
        aliases: &std::collections::HashMap<String, String>,
    ) -> Result<std::collections::HashSet<String>, AppError> {
        // Inject the (small) alias map as a VALUES-backed CTE and canonicalize
        // each row's portal before counting. The LEFT JOIN leaves non-aliased
        // portals unchanged, so an empty map reproduces the plain-portal count.
        let alias_urls: Vec<String> = aliases.keys().cloned().collect();
        let canonical_urls: Vec<String> =
            alias_urls.iter().map(|url| aliases[url].clone()).collect();

        let rows: Vec<DuplicateTitleRow> = sqlx::query_as(
            "WITH alias_map(alias_url, canonical_url) AS ( \
                 SELECT * FROM UNNEST($1::text[], $2::text[]) \
             ) \
             SELECT LOWER(d.title) AS title FROM datasets d \
             LEFT JOIN alias_map a \
                 ON TRIM(TRAILING '/' FROM d.source_portal) = a.alias_url \
             GROUP BY LOWER(d.title) \
             HAVING COUNT(DISTINCT COALESCE( \
                 a.canonical_url, TRIM(TRAILING '/' FROM d.source_portal) \
             )) > 1",
        )
        .bind(&alias_urls)
        .bind(&canonical_urls)
        .fetch_all(&self.pool)
        .await
        .map_err(|e| AppError::DatabaseError(e.to_string()))?;

        Ok(rows.into_iter().map(|r| r.title).collect())
    }
}

/// Internal struct for sqlx row mapping. Converts to the domain `Dataset` type.
#[derive(sqlx::FromRow)]
struct DatasetRow {
    id: Uuid,
    original_id: String,
    source_portal: String,
    url: String,
    title: String,
    description: Option<String>,
    record_kind: String,
    embedding: Option<Vector>,
    metadata: Json<serde_json::Value>,
    first_seen_at: DateTime<Utc>,
    last_updated_at: DateTime<Utc>,
    content_hash: Option<String>,
    is_stale: bool,
}

impl From<DatasetRow> for Dataset {
    fn from(row: DatasetRow) -> Self {
        Dataset {
            id: row.id,
            original_id: row.original_id,
            source_portal: row.source_portal,
            url: row.url,
            title: row.title,
            description: row.description,
            record_kind: row.record_kind.parse().unwrap_or_default(),
            embedding: row.embedding.map(|v| v.to_vec()),
            metadata: row.metadata.0,
            first_seen_at: row.first_seen_at,
            last_updated_at: row.last_updated_at,
            content_hash: row.content_hash,
            is_stale: row.is_stale,
        }
    }
}

/// Helper struct for deserializing duplicate title query results
#[derive(sqlx::FromRow)]
struct DuplicateTitleRow {
    title: String,
}

/// Helper struct for deserializing stats query results
#[derive(sqlx::FromRow)]
struct StatsRow {
    total: Option<i64>,
    with_embeddings: Option<i64>,
    portals: Option<i64>,
    last_update: Option<DateTime<Utc>>,
    stale: Option<i64>,
}

/// Helper struct for deserializing search query results
#[derive(sqlx::FromRow)]
struct SearchResultRow {
    id: Uuid,
    original_id: String,
    source_portal: String,
    url: String,
    title: String,
    description: Option<String>,
    record_kind: String,
    embedding: Option<Vector>,
    metadata: Json<serde_json::Value>,
    first_seen_at: DateTime<Utc>,
    last_updated_at: DateTime<Utc>,
    content_hash: Option<String>,
    is_stale: bool,
    similarity_score: f64,
}

/// Helper struct for deserializing hash lookup query results
#[derive(sqlx::FromRow)]
struct HashRow {
    original_id: String,
    content_hash: Option<String>,
}

/// Represents the sync status for a portal, used for incremental harvesting.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct PortalSyncStatus {
    pub portal_url: String,
    pub last_successful_sync: Option<DateTime<Utc>>,
    pub last_sync_mode: Option<String>,
    pub sync_status: Option<String>,
    pub datasets_synced: i32,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

/// Represents the embedding provider configuration stored in the database.
#[derive(Debug, Clone, sqlx::FromRow)]
pub struct EmbeddingConfigRow {
    pub provider_name: String,
    pub model_name: String,
    pub dimension: i32,
}

// =============================================================================
// Trait Implementation: DatasetStore
// =============================================================================

impl ceres_core::traits::DatasetStore for DatasetRepository {
    async fn get_by_id(&self, id: Uuid) -> Result<Option<Dataset>, AppError> {
        DatasetRepository::get(self, id).await
    }

    async fn get_hashes_for_portal(
        &self,
        portal_url: &str,
    ) -> Result<HashMap<String, Option<String>>, AppError> {
        DatasetRepository::get_hashes_for_portal(self, portal_url).await
    }

    async fn update_timestamp_only(
        &self,
        portal_url: &str,
        original_id: &str,
    ) -> Result<(), AppError> {
        DatasetRepository::update_timestamp_only(self, portal_url, original_id).await?;
        Ok(())
    }

    async fn batch_update_timestamps(
        &self,
        portal_url: &str,
        original_ids: &[String],
    ) -> Result<u64, AppError> {
        DatasetRepository::batch_update_timestamps(self, portal_url, original_ids).await
    }

    async fn mark_stale_datasets(
        &self,
        portal_url: &str,
        sync_start: DateTime<Utc>,
    ) -> Result<u64, AppError> {
        DatasetRepository::mark_stale_datasets(self, portal_url, sync_start).await
    }

    async fn mark_stale_by_exclusion(
        &self,
        portal_url: &str,
        seen_ids: &[String],
    ) -> Result<u64, AppError> {
        DatasetRepository::mark_stale_by_exclusion(self, portal_url, seen_ids).await
    }

    async fn count_live_datasets(&self, portal_url: &str) -> Result<usize, AppError> {
        DatasetRepository::count_live_datasets(self, portal_url).await
    }

    async fn upsert(&self, dataset: &NewDataset) -> Result<Uuid, AppError> {
        DatasetRepository::upsert(self, dataset).await
    }

    async fn batch_upsert(&self, datasets: &[NewDataset]) -> Result<Vec<Uuid>, AppError> {
        DatasetRepository::batch_upsert(self, datasets).await
    }

    async fn search(
        &self,
        query_vector: Vec<f32>,
        limit: usize,
    ) -> Result<Vec<SearchResult>, AppError> {
        DatasetRepository::search(self, query_vector, limit).await
    }

    fn list_stream<'a>(
        &'a self,
        portal_filter: Option<&'a str>,
        limit: Option<usize>,
    ) -> BoxStream<'a, Result<Dataset, AppError>> {
        DatasetRepository::list_all_stream(self, portal_filter, limit)
    }

    async fn get_last_sync_time(
        &self,
        portal_url: &str,
    ) -> Result<Option<DateTime<Utc>>, AppError> {
        let status = DatasetRepository::get_sync_status(self, portal_url).await?;
        Ok(status.and_then(|s| s.last_successful_sync))
    }

    async fn record_sync_status(
        &self,
        portal_url: &str,
        sync_time: DateTime<Utc>,
        sync_mode: Option<SyncMode>,
        sync_status: SyncStatus,
        datasets_synced: i32,
    ) -> Result<(), AppError> {
        DatasetRepository::upsert_sync_status(
            self,
            portal_url,
            sync_time,
            sync_mode.map(|m| m.as_str()).unwrap_or("unknown"),
            sync_status.as_str(),
            datasets_synced,
        )
        .await
    }

    async fn get_duplicate_titles(
        &self,
        aliases: &std::collections::HashMap<String, String>,
    ) -> Result<std::collections::HashSet<String>, AppError> {
        DatasetRepository::get_cross_portal_duplicate_titles(self, aliases).await
    }

    async fn list_pending_embeddings(
        &self,
        portal_filter: Option<&str>,
        limit: Option<usize>,
    ) -> Result<Vec<Dataset>, AppError> {
        DatasetRepository::list_pending_embeddings(self, portal_filter, limit).await
    }

    async fn count_pending_embeddings(&self, portal_filter: Option<&str>) -> Result<i64, AppError> {
        DatasetRepository::count_pending_embeddings(self, portal_filter).await
    }

    async fn health_check(&self) -> Result<(), AppError> {
        DatasetRepository::health_check(self).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_new_dataset_structure() {
        let title = "Test Dataset";
        let description = Some("Test description".to_string());
        let content_hash = NewDataset::compute_content_hash(title, description.as_deref());

        let new_dataset = NewDataset {
            record_kind: ceres_core::CatalogRecordKind::Dataset,
            original_id: "test-id".to_string(),
            source_portal: "https://example.com".to_string(),
            url: "https://example.com/dataset/test".to_string(),
            title: title.to_string(),
            description,
            embedding: Some(vec![0.1, 0.2, 0.3]),
            metadata: json!({"key": "value"}),
            content_hash,
        };

        assert_eq!(new_dataset.original_id, "test-id");
        assert_eq!(new_dataset.title, "Test Dataset");
        assert!(new_dataset.embedding.is_some());
        assert_eq!(new_dataset.content_hash.len(), 64);
    }

    #[test]
    fn test_metadata_serialization() {
        let metadata = json!({
            "organization": "test-org",
            "tags": ["tag1", "tag2"]
        });

        let serialized = serde_json::to_value(&metadata).unwrap();
        assert!(serialized.is_object());
        assert_eq!(serialized["organization"], "test-org");
    }
}
