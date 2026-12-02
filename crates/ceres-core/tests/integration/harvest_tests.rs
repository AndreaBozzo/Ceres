//! Integration tests for HarvestService.
//!
//! These tests verify the core harvesting logic using mock implementations.
//! After the harvest/embedding split (#121), HarvestService only handles
//! metadata harvesting — datasets are stored with `embedding: None`.

use crate::integration::common::{MockDatasetStore, MockPortalClientFactory, MockPortalData};
use ceres_core::HarvestConfig;
use ceres_core::harvest::HarvestService;
use tokio_util::sync::CancellationToken;

const TEST_PORTAL_URL: &str = "https://test-portal.example.com";

/// Test 1: Verify that harvesting creates a new dataset (without embedding).
///
/// When a portal has a dataset that doesn't exist in the store,
/// the harvest should:
/// - Fetch the dataset from the portal
/// - Store the dataset with embedding = None
#[tokio::test]
async fn test_harvest_creates_new_dataset() {
    // Arrange
    let datasets = vec![MockPortalData {
        id: "dataset-001".to_string(),
        title: "Climate Data 2024".to_string(),
        description: Some("Annual climate measurements for 2024".to_string()),
    }];

    let store = MockDatasetStore::new();
    let factory = MockPortalClientFactory::new(datasets);

    let config = HarvestConfig {
        concurrency: 1,
        force_full_sync: true,
        ..Default::default()
    };
    let service = HarvestService::with_config(store.clone(), factory, config);

    // Act
    let stats = service.sync_portal(TEST_PORTAL_URL).await.unwrap();

    // Assert
    assert_eq!(stats.created, 1, "Should have created 1 dataset");
    assert_eq!(stats.updated, 0, "Should have updated 0 datasets");
    assert_eq!(stats.unchanged, 0, "Should have 0 unchanged datasets");
    assert_eq!(stats.failed, 0, "Should have 0 failed datasets");
    assert_eq!(stats.total(), 1, "Total should be 1");

    // Verify the dataset was stored
    assert!(
        store.contains(TEST_PORTAL_URL, "dataset-001"),
        "Dataset should be stored"
    );

    // After the split, harvest stores datasets WITHOUT embeddings
    let stored = store.get(TEST_PORTAL_URL, "dataset-001").unwrap();
    assert!(
        stored.embedding.is_none(),
        "Dataset should NOT have an embedding (harvest-only)"
    );
}

/// Test 2: Verify that unchanged datasets are skipped.
///
/// When a dataset already exists in the store with the same content hash,
/// the harvest should:
/// - Mark the dataset as unchanged
/// - Not re-upsert the dataset
#[tokio::test]
async fn test_harvest_skips_unchanged_dataset() {
    // Arrange
    let datasets = vec![MockPortalData {
        id: "dataset-002".to_string(),
        title: "Population Statistics".to_string(),
        description: Some("City population data".to_string()),
    }];

    let store = MockDatasetStore::new();
    let factory = MockPortalClientFactory::new(datasets);

    let config = HarvestConfig {
        concurrency: 1,
        force_full_sync: true,
        ..Default::default()
    };
    let service = HarvestService::with_config(store.clone(), factory, config);

    // First harvest - should create
    let stats1 = service.sync_portal(TEST_PORTAL_URL).await.unwrap();
    assert_eq!(stats1.created, 1, "First harvest should create 1 dataset");

    // Second harvest with same data - should be unchanged
    let stats2 = service.sync_portal(TEST_PORTAL_URL).await.unwrap();

    // Assert
    assert_eq!(stats2.created, 0, "Second harvest should create 0 datasets");
    assert_eq!(stats2.updated, 0, "Second harvest should update 0 datasets");
    assert_eq!(
        stats2.unchanged, 1,
        "Second harvest should have 1 unchanged"
    );
    assert_eq!(stats2.failed, 0, "Should have 0 failed datasets");

    // Store should still have exactly 1 dataset
    assert_eq!(store.len(), 1, "Store should have exactly 1 dataset");
}

// =============================================================================
// Batch upsert tests (#95 / #121)
// =============================================================================

/// Test: Multiple new datasets are created in a batch.
///
/// Verifies that the two-phase pipeline (pre-process → batch upsert)
/// correctly processes multiple datasets.
#[tokio::test]
async fn test_harvest_batch_creates_multiple_datasets() {
    let datasets: Vec<MockPortalData> = (0..5)
        .map(|i| MockPortalData {
            id: format!("batch-ds-{}", i),
            title: format!("Batch Dataset {}", i),
            description: Some(format!("Description for dataset {}", i)),
        })
        .collect();

    let store = MockDatasetStore::new();
    let factory = MockPortalClientFactory::new(datasets);

    let config = HarvestConfig {
        concurrency: 2,
        force_full_sync: true,
        ..Default::default()
    };
    let service = HarvestService::with_config(store.clone(), factory, config);

    let stats = service.sync_portal(TEST_PORTAL_URL).await.unwrap();

    assert_eq!(stats.created, 5, "Should have created 5 datasets");
    assert_eq!(stats.failed, 0, "Should have 0 failed datasets");
    assert_eq!(stats.total(), 5, "Total should be 5");

    // Verify all datasets were stored (without embeddings)
    for i in 0..5 {
        let id = format!("batch-ds-{}", i);
        assert!(
            store.contains(TEST_PORTAL_URL, &id),
            "Dataset {} should be stored",
            id
        );
        let stored = store.get(TEST_PORTAL_URL, &id).unwrap();
        assert!(
            stored.embedding.is_none(),
            "Dataset {} should NOT have an embedding (harvest-only)",
            id
        );
    }
}

/// Test: Mix of new and unchanged datasets with batching.
///
/// First harvest creates all datasets. Second harvest should detect
/// unchanged datasets in Phase 1 and skip them.
#[tokio::test]
async fn test_harvest_batch_with_unchanged_mixed() {
    // First harvest: 3 datasets
    let datasets = vec![
        MockPortalData {
            id: "ds-a".to_string(),
            title: "Dataset A".to_string(),
            description: Some("Description A".to_string()),
        },
        MockPortalData {
            id: "ds-b".to_string(),
            title: "Dataset B".to_string(),
            description: Some("Description B".to_string()),
        },
        MockPortalData {
            id: "ds-c".to_string(),
            title: "Dataset C".to_string(),
            description: Some("Description C".to_string()),
        },
    ];

    let store = MockDatasetStore::new();
    let factory = MockPortalClientFactory::new(datasets);

    let config = HarvestConfig {
        concurrency: 1,
        force_full_sync: true,
        ..Default::default()
    };
    let service = HarvestService::with_config(store.clone(), factory, config);

    // First harvest
    let stats1 = service.sync_portal(TEST_PORTAL_URL).await.unwrap();
    assert_eq!(stats1.created, 3, "First harvest should create 3 datasets");

    // Second harvest with same data
    let stats2 = service.sync_portal(TEST_PORTAL_URL).await.unwrap();
    assert_eq!(
        stats2.unchanged, 3,
        "Second harvest should have 3 unchanged"
    );
    assert_eq!(stats2.created, 0, "Second harvest should create 0 datasets");
    assert_eq!(stats2.failed, 0, "Should have 0 failed datasets");
}

/// Test: Small upsert batch size creates multiple batches.
///
/// With upsert_batch_size=2 and 5 datasets, we should get 3 batches (2+2+1).
/// All datasets should still be processed correctly.
#[tokio::test]
async fn test_harvest_upsert_batch_size_respected() {
    let datasets: Vec<MockPortalData> = (0..5)
        .map(|i| MockPortalData {
            id: format!("small-batch-{}", i),
            title: format!("Small Batch Dataset {}", i),
            description: Some(format!("Description {}", i)),
        })
        .collect();

    let store = MockDatasetStore::new();
    let factory = MockPortalClientFactory::new(datasets);

    let config = HarvestConfig {
        concurrency: 1,
        upsert_batch_size: 2, // Small batch size
        force_full_sync: true,
        ..Default::default()
    };
    let service = HarvestService::with_config(store.clone(), factory, config);

    let stats = service.sync_portal(TEST_PORTAL_URL).await.unwrap();

    assert_eq!(stats.created, 5, "Should have created all 5 datasets");
    assert_eq!(stats.failed, 0, "Should have 0 failed datasets");

    // Verify all datasets stored correctly
    for i in 0..5 {
        let id = format!("small-batch-{}", i);
        assert!(
            store.contains(TEST_PORTAL_URL, &id),
            "Dataset {} should be stored",
            id
        );
    }
}

// =============================================================================
// Dry-run tests (#99)
// =============================================================================

/// Test: Dry run collects stats without writing to DB.
///
/// With `dry_run: true`, the harvest should:
/// - Fetch datasets from the portal (validates connectivity)
/// - Compute content hashes and compare against existing data
/// - Return accurate created/updated/unchanged counts
/// - NOT upsert any datasets to the store
/// - NOT record sync status
#[tokio::test]
async fn test_harvest_dry_run_no_side_effects() {
    let datasets = vec![
        MockPortalData {
            id: "dry-1".to_string(),
            title: "Dry Run Dataset 1".to_string(),
            description: Some("Description 1".to_string()),
        },
        MockPortalData {
            id: "dry-2".to_string(),
            title: "Dry Run Dataset 2".to_string(),
            description: Some("Description 2".to_string()),
        },
        MockPortalData {
            id: "dry-3".to_string(),
            title: "Dry Run Dataset 3".to_string(),
            description: Some("Description 3".to_string()),
        },
    ];

    let store = MockDatasetStore::new();
    let factory = MockPortalClientFactory::new(datasets);

    let config = HarvestConfig {
        concurrency: 1,
        force_full_sync: true,
        dry_run: true,
        ..Default::default()
    };
    let service = HarvestService::with_config(store.clone(), factory, config);

    let stats = service.sync_portal(TEST_PORTAL_URL).await.unwrap();

    // Stats should reflect what would happen
    assert_eq!(
        stats.created, 3,
        "Should report 3 datasets would be created"
    );
    assert_eq!(stats.failed, 0, "Should have 0 failed datasets");

    // Store should be empty — no upserts in dry-run
    assert!(
        store.is_empty(),
        "Store should be empty in dry-run mode (no upserts)"
    );

    // No sync status should be recorded
    let sync_history = store.sync_history.lock().unwrap();
    assert!(
        sync_history.is_empty(),
        "No sync status should be recorded in dry-run mode"
    );
}

/// Test: Dry run correctly reports unchanged datasets.
///
/// When datasets already exist in the store, dry-run should detect them
/// as unchanged without modifying anything.
#[tokio::test]
async fn test_harvest_dry_run_detects_unchanged() {
    let datasets = vec![MockPortalData {
        id: "existing-1".to_string(),
        title: "Existing Dataset".to_string(),
        description: Some("Already harvested".to_string()),
    }];

    let store = MockDatasetStore::new();
    let factory = MockPortalClientFactory::new(datasets);

    // First: normal harvest to populate the store
    let normal_config = HarvestConfig {
        concurrency: 1,
        force_full_sync: true,
        ..Default::default()
    };
    let service = HarvestService::with_config(store.clone(), factory.clone(), normal_config);
    let stats1 = service.sync_portal(TEST_PORTAL_URL).await.unwrap();
    assert_eq!(stats1.created, 1, "Normal harvest should create 1 dataset");
    assert_eq!(store.len(), 1, "Store should have 1 dataset");

    // Clear sync history from the normal harvest
    store.sync_history.lock().unwrap().clear();

    // Second: dry-run harvest — should detect unchanged, not modify store
    let dry_config = HarvestConfig {
        concurrency: 1,
        force_full_sync: true,
        dry_run: true,
        ..Default::default()
    };
    let dry_service = HarvestService::with_config(store.clone(), factory, dry_config);
    let stats2 = dry_service.sync_portal(TEST_PORTAL_URL).await.unwrap();

    assert_eq!(
        stats2.unchanged, 1,
        "Dry run should detect 1 unchanged dataset"
    );
    assert_eq!(stats2.created, 0, "Dry run should report 0 created");
    assert_eq!(store.len(), 1, "Store should still have exactly 1 dataset");

    // No sync status should be recorded for dry-run
    let sync_history = store.sync_history.lock().unwrap();
    assert!(
        sync_history.is_empty(),
        "No sync status should be recorded in dry-run mode"
    );
}

#[tokio::test]
async fn partial_stream_saves_later_progress_without_marking_stale_or_advancing_sync() {
    let datasets = vec![
        MockPortalData {
            id: "readable-1".into(),
            title: "Readable 1".into(),
            description: None,
        },
        MockPortalData {
            id: "readable-2".into(),
            title: "Readable 2".into(),
            description: None,
        },
    ];
    let store = MockDatasetStore::new();
    let factory = MockPortalClientFactory::new(datasets).with_terminal_skip_count(1);
    let service = HarvestService::with_config(
        store.clone(),
        factory,
        HarvestConfig {
            force_full_sync: true,
            ..Default::default()
        },
    );

    let result = service
        .sync_portal_cancellable(TEST_PORTAL_URL, CancellationToken::new())
        .await
        .unwrap();

    assert!(result.is_partial());
    assert_eq!(result.stats.created, 2);
    assert_eq!(result.stats.skipped, 1);
    assert!(store.contains(TEST_PORTAL_URL, "readable-1"));
    assert!(store.contains(TEST_PORTAL_URL, "readable-2"));
    assert_eq!(store.stale_mark_calls(), 0);
    let history = store.sync_history.lock().unwrap();
    assert_eq!(history.len(), 1);
    assert_eq!(history[0].sync_status, "partial");
}

#[tokio::test]
async fn dry_run_preserves_partial_stream_status() {
    let datasets = vec![MockPortalData {
        id: "readable".into(),
        title: "Readable".into(),
        description: None,
    }];
    let store = MockDatasetStore::new();
    let factory = MockPortalClientFactory::new(datasets).with_terminal_skip_count(1);
    let service = HarvestService::with_config(
        store.clone(),
        factory,
        HarvestConfig {
            dry_run: true,
            force_full_sync: true,
            ..Default::default()
        },
    );

    let result = service
        .sync_portal_cancellable(TEST_PORTAL_URL, CancellationToken::new())
        .await
        .unwrap();

    assert!(result.is_partial());
    assert_eq!(result.stats.created, 1);
    assert_eq!(result.stats.skipped, 1);
    assert!(store.is_empty());
    assert!(store.sync_history.lock().unwrap().is_empty());
}

fn portal_data(ids: &[&str]) -> Vec<MockPortalData> {
    ids.iter()
        .map(|id| MockPortalData {
            id: id.to_string(),
            title: format!("Title {id}"),
            description: None,
        })
        .collect()
}

/// Stores `stored` with a full sync, then syncs incrementally against a portal
/// that now holds `on_portal` and reports `modified` as changed.
async fn sync_incrementally(
    stored: &[&str],
    on_portal: &[&str],
    modified: &[&str],
    count_matches_catalog: bool,
    dry_run: bool,
) -> (MockDatasetStore, ceres_core::SyncStats) {
    let store = MockDatasetStore::new();
    HarvestService::new(
        store.clone(),
        MockPortalClientFactory::new(portal_data(stored)),
    )
    .sync_portal(TEST_PORTAL_URL)
    .await
    .unwrap();

    let store = store.with_last_sync(chrono::Utc::now());
    let factory = MockPortalClientFactory::new(portal_data(on_portal))
        .incremental(modified, count_matches_catalog);
    let stats = HarvestService::with_config(
        store.clone(),
        factory,
        HarvestConfig {
            dry_run,
            ..Default::default()
        },
    )
    .sync_portal(TEST_PORTAL_URL)
    .await
    .unwrap();
    (store, stats)
}

#[tokio::test]
async fn incremental_sync_marks_removed_datasets_stale() {
    let (store, stats) =
        sync_incrementally(&["a", "b", "c"], &["b", "c", "new"], &["new"], true, false).await;

    assert_eq!(store.stale_ids(), ["a"]);
    assert_eq!((stats.created, stats.unchanged), (1, 2));
}

#[tokio::test]
async fn empty_incremental_sync_marks_removed_datasets_stale() {
    let (store, _) = sync_incrementally(&["a", "b"], &["b"], &[], true, false).await;
    assert_eq!(store.stale_ids(), ["a"]);
}

#[tokio::test]
async fn incremental_sync_keeps_its_result_without_removals() {
    let (store, stats) = sync_incrementally(&["a"], &["a", "new"], &["new"], true, false).await;
    assert!(store.stale_ids().is_empty());
    // One call from the first full sync, none from the incremental one.
    assert_eq!(store.stale_mark_calls(), 1);
    assert_eq!((stats.created, stats.unchanged), (1, 0));
}

#[tokio::test]
async fn collapsed_portal_count_does_not_mark_the_catalog_stale() {
    for on_portal in [&["a"][..], &[]] {
        let (store, _) = sync_incrementally(&["a", "b", "c"], on_portal, &[], true, false).await;
        assert!(store.stale_ids().is_empty(), "{on_portal:?}");
    }
}

#[tokio::test]
async fn incomparable_portal_count_is_not_used() {
    let (store, _) = sync_incrementally(&["a", "b"], &["b"], &[], false, false).await;
    assert!(store.stale_ids().is_empty());
}

#[tokio::test]
async fn dry_run_does_not_follow_up_on_removals() {
    let (store, stats) = sync_incrementally(&["a", "b"], &["b"], &[], true, true).await;
    assert!(store.stale_ids().is_empty());
    assert_eq!(stats.total(), 0, "the incremental pass had nothing to read");
}
