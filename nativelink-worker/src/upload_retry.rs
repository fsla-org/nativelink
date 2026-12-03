// Copyright 2026 Trace Machina, Inc. All rights reserved.
//
// Licensed under the Functional Source License, Version 1.1, Apache 2.0 Future License (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//    See LICENSE file for details
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! A transient failure of an output upload is retried, not the action: the
//! action's outputs stay on the worker's disk, so only the upload is made
//! again (each try reopens the file from disk), with a doubling backoff and
//! a bound, after which the failure is the action's as before.

use core::future::Future;
use core::time::Duration;

use nativelink_error::{Code, Error};
use tracing::warn;

/// How many tries an output upload gets and how long it waits between them.
#[derive(Clone, Copy, Debug)]
pub struct UploadRetry {
    /// Total tries, the first included.
    pub tries: u32,
    /// The wait after the first failed try; it doubles after each next one.
    pub first_delay: Duration,
}

/// 5 tries, waiting 8 s, 16 s, 32 s and 64 s between them: 120 s of waiting
/// at most (a try's own time is not counted; the upload timeout of the
/// action still bounds the whole).
pub const DEFAULT_UPLOAD_RETRY: UploadRetry = UploadRetry {
    tries: 5,
    first_delay: Duration::from_secs(8),
};

/// Whether an error from a store write can pass by itself: the transport
/// failed or the far side was busy or gone. Anything else (`NotFound`,
/// `InvalidArgument`, `PermissionDenied`, `FailedPrecondition`, ...) is final.
#[must_use]
pub fn is_transient_upload_error(err: &Error) -> bool {
    if matches!(
        err.code,
        Code::Unavailable
            | Code::DeadlineExceeded
            | Code::Aborted
            | Code::Internal
            | Code::DataLoss
            | Code::ResourceExhausted
    ) {
        return true;
    }
    // A reset or closed stream that surfaced under another code.
    let text = format!("{err:?}").to_lowercase();
    [
        "receiver disconnected",
        "connection reset",
        "broken pipe",
        "stream closed",
        "keepalivetimedout",
    ]
    .iter()
    .any(|needle| text.contains(needle))
}

/// Runs `attempt` (given the try's number from 0) until it succeeds, fails
/// with a non-transient error (returned at once) or the tries are spent (the
/// last error is returned).
pub async fn retry_upload<T, F, Fut>(
    what: &str,
    policy: UploadRetry,
    mut attempt: F,
) -> Result<T, Error>
where
    F: FnMut(u32) -> Fut,
    Fut: Future<Output = Result<T, Error>>,
{
    let mut delay = policy.first_delay;
    let mut n = 0;
    loop {
        match attempt(n).await {
            Ok(v) => return Ok(v),
            Err(err) => {
                n += 1;
                if n >= policy.tries || !is_transient_upload_error(&err) {
                    return Err(err);
                }
                warn!(
                    what,
                    try_number = n,
                    tries = policy.tries,
                    delay_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX),
                    ?err,
                    "output upload failed transiently; retrying the upload from disk",
                );
                tokio::time::sleep(delay).await;
                delay = delay.saturating_mul(2);
            }
        }
    }
}
