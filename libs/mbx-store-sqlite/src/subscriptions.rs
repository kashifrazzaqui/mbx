use mbx_types::{MbxError, Subscription, SubscriptionFilter};
use sqlx::{Row, SqlitePool, sqlite::SqliteRow};

use crate::agents::ms_to_utc;

fn sub_from_row(row: &SqliteRow) -> Result<Subscription, MbxError> {
    let filter: SubscriptionFilter = serde_json::from_str(row.get("filter_json"))
        .map_err(|e| MbxError::StorageError(e.to_string()))?;
    let wake_i64: i64 = row.get("wake_on_routine");
    let coalesce_i64: i64 = row.get("coalesce_window_ms");
    let rate_i64: i64 = row.get("max_rate_per_min");

    Ok(Subscription {
        subscription_id: row.get("subscription_id"),
        subscriber_id: row.get("subscriber_id"),
        filter,
        wake_on_routine: wake_i64 != 0,
        coalesce_window_ms: u64::try_from(coalesce_i64).unwrap_or(2_000),
        max_rate_per_min: u32::try_from(rate_i64).unwrap_or(30),
        created_at: ms_to_utc(row.get("created_at"))?,
    })
}

pub(crate) async fn create_subscription(
    pool: &SqlitePool,
    sub: &Subscription,
) -> Result<Subscription, MbxError> {
    let filter_json =
        serde_json::to_string(&sub.filter).map_err(|e| MbxError::StorageError(e.to_string()))?;
    sqlx::query(
        "INSERT INTO subscriptions (
            subscription_id, subscriber_id, filter_json,
            wake_on_routine, coalesce_window_ms, max_rate_per_min, created_at
         ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
    )
    .bind(&sub.subscription_id)
    .bind(&sub.subscriber_id)
    .bind(&filter_json)
    .bind(i64::from(sub.wake_on_routine))
    .bind(sub.coalesce_window_ms as i64)
    .bind(i64::from(sub.max_rate_per_min))
    .bind(sub.created_at.timestamp_millis())
    .execute(pool)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;
    Ok(sub.clone())
}

pub(crate) async fn delete_subscription(
    pool: &SqlitePool,
    subscriber_id: &str,
    subscription_id: &str,
) -> Result<bool, MbxError> {
    let res =
        sqlx::query("DELETE FROM subscriptions WHERE subscription_id = ?1 AND subscriber_id = ?2")
            .bind(subscription_id)
            .bind(subscriber_id)
            .execute(pool)
            .await
            .map_err(|e| MbxError::StorageError(e.to_string()))?;
    Ok(res.rows_affected() > 0)
}

pub(crate) async fn list_subscriptions_for_subscriber(
    pool: &SqlitePool,
    subscriber_id: &str,
) -> Result<Vec<Subscription>, MbxError> {
    let rows = sqlx::query(
        "SELECT subscription_id, subscriber_id, filter_json,
                wake_on_routine, coalesce_window_ms, max_rate_per_min, created_at
         FROM subscriptions WHERE subscriber_id = ?1 ORDER BY created_at ASC",
    )
    .bind(subscriber_id)
    .fetch_all(pool)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;
    rows.iter().map(sub_from_row).collect()
}

pub(crate) async fn list_all_subscriptions(
    pool: &SqlitePool,
) -> Result<Vec<Subscription>, MbxError> {
    let rows = sqlx::query(
        "SELECT subscription_id, subscriber_id, filter_json,
                wake_on_routine, coalesce_window_ms, max_rate_per_min, created_at
         FROM subscriptions ORDER BY created_at ASC",
    )
    .fetch_all(pool)
    .await
    .map_err(|e| MbxError::StorageError(e.to_string()))?;
    rows.iter().map(sub_from_row).collect()
}
