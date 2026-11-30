use std::pin::Pin;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::{Context, Poll};

use futures::Stream;

type Shared<S> = Arc<Mutex<Option<Pin<Box<S>>>>>;

/// Wraps `stream` so that it can be forcibly dropped by the returned [`DetachGuard`].
///
/// This is useful when a stream is handed off to another task (for example, as the body of an
/// HTTP request) which may keep it alive longer than the caller expects. Once the guard is
/// dropped, the inner stream is dropped immediately on the caller's side and the
/// [`Detachable`] stream terminates.
///
/// This is required for multipart fields: `multra` only allows one live field per multipart
/// stream, and fails with a lock failure if a previous field is still referenced elsewhere.
pub fn detachable<S>(stream: S) -> (Detachable<S>, DetachGuard<S>) {
    let shared: Shared<S> = Arc::new(Mutex::new(Some(Box::pin(stream))));
    (
        Detachable {
            inner: Arc::clone(&shared),
        },
        DetachGuard { inner: shared },
    )
}

/// A stream which can be detached from its inner stream via a [`DetachGuard`].
///
/// See [`detachable`].
pub struct Detachable<S> {
    inner: Shared<S>,
}

impl<S> Stream for Detachable<S>
where
    S: Stream,
{
    type Item = S::Item;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let mut inner = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        match inner.as_mut() {
            Some(stream) => stream.as_mut().poll_next(cx),
            None => Poll::Ready(None),
        }
    }
}

/// Drops the inner stream of the associated [`Detachable`] when dropped.
///
/// See [`detachable`].
#[must_use = "dropping the guard immediately detaches the stream"]
pub struct DetachGuard<S> {
    inner: Shared<S>,
}

impl<S> Drop for DetachGuard<S> {
    fn drop(&mut self) {
        let stream = self
            .inner
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .take();
        // Drop the stream after releasing the lock.
        drop(stream);
    }
}

#[cfg(test)]
mod tests {
    use futures::StreamExt;

    use super::*;

    #[tokio::test]
    async fn test_detach_drops_inner() {
        let marker = Arc::new(());
        let inner_marker = Arc::clone(&marker);
        let stream = futures::stream::iter([1, 2, 3]).map(move |x| {
            let _ = &inner_marker;
            x
        });

        let (mut stream, guard) = detachable(stream);
        assert_eq!(stream.next().await, Some(1));
        assert_eq!(Arc::strong_count(&marker), 2);

        drop(guard);
        assert_eq!(Arc::strong_count(&marker), 1);
        assert_eq!(stream.next().await, None);
    }
}
