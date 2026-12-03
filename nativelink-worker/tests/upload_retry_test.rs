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

use core::sync::atomic::{AtomicU32, Ordering};
use core::time::Duration;
use std::sync::Arc;

use nativelink_error::{Code, Error, make_err};
use nativelink_worker::upload_retry::{UploadRetry, is_transient_upload_error, retry_upload};

const FAST: UploadRetry = UploadRetry {
    tries: 5,
    first_delay: Duration::from_millis(1),
};

/// A store that fails the first `n` writes with `code`, then accepts.
async fn flaky(n: u32, code: Code, policy: UploadRetry) -> (Result<u32, Error>, u32) {
    let calls = Arc::new(AtomicU32::new(0));
    let c = calls.clone();
    let res = retry_upload("test", policy, move |_| {
        let c = c.clone();
        async move {
            let k = c.fetch_add(1, Ordering::SeqCst);
            if k < n {
                Err(make_err!(
                    code,
                    "Failed to write to data, receiver disconnected"
                ))
            } else {
                Ok(k)
            }
        }
    })
    .await;
    (res, calls.load(Ordering::SeqCst))
}

#[nativelink_macro::nativelink_test]
async fn a_transient_failure_is_retried_until_the_store_accepts() {
    for code in [
        Code::Unavailable,
        Code::DeadlineExceeded,
        Code::Aborted,
        Code::Internal,
        Code::DataLoss,
        Code::ResourceExhausted,
    ] {
        let (res, calls) = flaky(4, code, FAST).await;
        assert_eq!(res.unwrap(), 4, "{code:?}");
        assert_eq!(calls, 5, "{code:?}");
    }
}

#[nativelink_macro::nativelink_test]
async fn the_failure_stands_after_five_tries() {
    let (res, calls) = flaky(99, Code::Unavailable, FAST).await;
    assert_eq!(res.unwrap_err().code, Code::Unavailable);
    assert_eq!(calls, 5);
}

#[nativelink_macro::nativelink_test]
async fn a_non_transient_error_fails_at_once() {
    for code in [
        Code::NotFound,
        Code::InvalidArgument,
        Code::PermissionDenied,
        Code::FailedPrecondition,
    ] {
        // Even with a message that looks like a reset: the code here is
        // judged first, but the text rule is for codes outside the list, so
        // use a plain message.
        let calls = Arc::new(AtomicU32::new(0));
        let c = calls.clone();
        let res: Result<(), Error> = retry_upload("test", FAST, move |_| {
            let c = c.clone();
            async move {
                c.fetch_add(1, Ordering::SeqCst);
                Err(make_err!(code, "no such digest"))
            }
        })
        .await;
        assert_eq!(res.unwrap_err().code, code);
        assert_eq!(calls.load(Ordering::SeqCst), 1, "{code:?}");
    }
}

#[test]
fn a_reset_stream_under_another_code_is_transient() {
    assert!(is_transient_upload_error(&make_err!(
        Code::Unknown,
        "h2 protocol error: connection reset by peer"
    )));
    assert!(!is_transient_upload_error(&make_err!(
        Code::Unknown,
        "bad thing"
    )));
}

/// The upload is made again from the file on disk: the second try reads the
/// bytes the first left in place.
#[nativelink_macro::nativelink_test]
async fn each_try_reads_the_file_again_from_disk() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("out.bin");
    std::fs::write(&path, b"output bytes").unwrap();
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let s = seen.clone();
    let p = path.clone();
    let res = retry_upload("file", FAST, move |n| {
        let (s, p) = (s.clone(), p.clone());
        async move {
            let bytes = tokio::fs::read(&p)
                .await
                .map_err(|e| make_err!(Code::Internal, "{e}"))?;
            s.lock().unwrap().push(bytes);
            if n < 2 {
                Err(make_err!(Code::Unavailable, "service unavailable"))
            } else {
                Ok(())
            }
        }
    })
    .await;
    res.unwrap();
    assert_eq!(seen.lock().unwrap().len(), 3);
    assert!(seen.lock().unwrap().iter().all(|b| b == b"output bytes"));
}
