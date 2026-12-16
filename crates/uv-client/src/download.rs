use std::fmt::Display;

use futures::io::{AsyncRead, AsyncReadExt, Take};

use uv_errors::format_bytes;

/// Read up to one byte past the expected size to distinguish an oversized download
/// from an exact fit. For resumed downloads, `offset` counts bytes already received.
pub async fn with_download_limit<R, T, E>(
    reader: R,
    expected_size: Option<u64>,
    offset: u64,
    distribution: impl Display,
    read: impl AsyncFnOnce(&mut Take<R>) -> Result<T, E>,
) -> Result<T, E>
where
    R: AsyncRead,
    E: From<DownloadTooLarge>,
{
    let expected_size = expected_size.filter(|&size| size < u64::MAX);
    let limit = expected_size.map_or(u64::MAX, |size| size.saturating_sub(offset) + 1);
    // Apply the limit before adapting to Tokio. Tokio's `Take` gives `Compat`
    // an uninitialized buffer, forcing it to zero the buffer on every poll.
    let mut reader = reader.take(limit);
    let result = read(&mut reader).await;

    // Hitting the limit can truncate an archive, so report it before any extraction error.
    if let Some(expected) = expected_size
        && reader.limit() == 0
    {
        return Err(DownloadTooLarge {
            distribution: distribution.to_string(),
            expected,
        }
        .into());
    }
    result
}

/// A distribution download exceeded its expected size.
#[derive(Debug, thiserror::Error)]
#[error(
    "Size mismatch for `{distribution}`: expected {}, but downloaded more",
    format_bytes(*expected),
)]
pub struct DownloadTooLarge {
    distribution: String,
    expected: u64,
}
