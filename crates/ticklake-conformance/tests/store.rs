use ticklake_conformance::{StoreScenario, load, run_store_scenario, scenarios};
use ticklake_s3::{S3Settings, S3Store};
use ticklake_store::{LocalStore, MemoryStore, ObjectStore, probe_conditional_writes, random_id};

/// Run what a target can run, and report every failure at once. Returns how many scenarios ran.
async fn run(can: &[&str], target: impl AsyncFn(&StoreScenario) -> Result<(), String>) -> usize {
    let (mut ran, mut failures) = (0, Vec::new());
    for path in scenarios("store") {
        let scenario: StoreScenario = load(&path);
        if scenario.requires.iter().all(|need| can.contains(&need.as_str())) {
            ran += 1;
            if let Err(error) = target(&scenario).await {
                failures.push(format!("{}: {error}", scenario.name));
            }
        }
    }
    assert!(failures.is_empty(), "{failures:#?}");
    ran
}

#[tokio::test]
async fn memory() {
    let ran = run(&["faults", "uploads"], async |scenario| {
        let store = MemoryStore::new().with_small_parts();
        run_store_scenario(scenario, &store, Some(&store)).await
    })
    .await;
    assert_eq!(ran, scenarios("store").len(), "the emulator runs every scenario");
}

#[tokio::test]
async fn local() {
    let ran = run(&["uploads"], async |scenario| {
        let root = std::env::temp_dir().join(format!("ticklake-{}", random_id().unwrap()));
        let store = LocalStore::open_with_small_parts(&root).unwrap();
        let done = run_store_scenario(scenario, &store, None).await;
        std::fs::remove_dir_all(&root).unwrap();
        done
    })
    .await;
    assert_eq!(ran, 10);
}

/// Against a real bucket: `TICKLAKE_TEST_S3_URL=s3://bucket/testing/<run-id>`. Every scenario has a
/// prefix of its own and deletes what it wrote.
#[tokio::test]
#[ignore = "needs a bucket"]
async fn s3() {
    let base = std::env::var("TICKLAKE_TEST_S3_URL").expect("TICKLAKE_TEST_S3_URL");
    assert!(base.contains("/testing/"), "tests write under testing/<run-id>");
    let open = || {
        let url = format!("{}/{}", base.trim_end_matches('/'), random_id().unwrap());
        S3Store::open(&url, &S3Settings::default()).unwrap()
    };
    probe_conditional_writes(&open(), "_ticklake/probe").await.unwrap();
    let ran = run(&[], async |scenario| {
        let store = open();
        let done = run_store_scenario(scenario, &store, None).await;
        for left in store.list("").await.unwrap() {
            store.delete(&left.key).await.unwrap();
        }
        done
    })
    .await;
    assert_eq!(ran, 9);

    let store = open();
    let parts = vec![vec![1u8; 5 << 20].into(), vec![2u8; 5 << 20].into(), vec![3u8; 7].into()];
    let done = store.put_parts("big", parts).await.unwrap();
    assert_eq!(done.size, (10 << 20) + 7);
    let end = store.get_range("big", (10 << 20) - 1..(10 << 20) + 100).await.unwrap();
    assert_eq!(end[..], [2, 3, 3, 3, 3, 3, 3, 3]);
    store.delete("big").await.unwrap();
    assert!(store.list("").await.unwrap().is_empty());
}
