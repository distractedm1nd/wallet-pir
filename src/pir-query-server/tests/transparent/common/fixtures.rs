//! Limit independent cold builds per test binary. Each fixture keeps its
//! normal request concurrency, worker pools and service deadlines.
static FIXTURES: tokio::sync::Semaphore = tokio::sync::Semaphore::const_new(2);

pub async fn acquire() -> tokio::sync::SemaphorePermit<'static> {
    FIXTURES.acquire().await.unwrap()
}
