use bytes::Bytes;
use futures_util::Stream;
use std::collections::HashMap;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

pub const STARVED_WINDOW: Duration = Duration::from_secs(30);
pub const STARVED_MIN_BYTES: u64 = 1024 * 1024;
pub const COOLDOWN_DURATION: Duration = Duration::from_secs(120);

#[derive(Clone, Default)]
pub struct CooldownRegistry {
    inner: Arc<Mutex<HashMap<String, Instant>>>,
}

impl CooldownRegistry {
    pub fn mark_starved(&self, key: &str) {
        if let Ok(mut guard) = self.inner.lock() {
            guard.insert(key.to_string(), Instant::now() + COOLDOWN_DURATION);
        }
    }

    pub fn remaining_secs(&self, key: &str) -> Option<u64> {
        let mut guard = self.inner.lock().ok()?;
        let until = *guard.get(key)?;
        let now = Instant::now();
        if now >= until {
            guard.remove(key);
            return None;
        }
        Some((until - now).as_secs().max(1))
    }

    pub fn active_count(&self) -> usize {
        let Ok(mut guard) = self.inner.lock() else {
            return 0;
        };
        let now = Instant::now();
        guard.retain(|_, until| *until > now);
        guard.len()
    }
}

pub type StarvedCallback = Arc<dyn Fn(&str) + Send + Sync>;

pub struct StarvedReadStream<S> {
    inner: S,
    file_key: String,
    cooldowns: CooldownRegistry,
    window: Duration,
    min_bytes: u64,
    upstream_wait: Duration,
    bytes_in_window: u64,
    pending_since: Option<Instant>,
    on_starved: Option<StarvedCallback>,
}

impl<S> StarvedReadStream<S> {
    pub fn new(
        inner: S,
        file_key: String,
        cooldowns: CooldownRegistry,
        on_starved: Option<StarvedCallback>,
    ) -> Self {
        Self::with_limits(
            inner,
            file_key,
            cooldowns,
            STARVED_WINDOW,
            STARVED_MIN_BYTES,
            on_starved,
        )
    }

    pub fn with_limits(
        inner: S,
        file_key: String,
        cooldowns: CooldownRegistry,
        window: Duration,
        min_bytes: u64,
        on_starved: Option<StarvedCallback>,
    ) -> Self {
        Self {
            inner,
            file_key,
            cooldowns,
            window,
            min_bytes,
            upstream_wait: Duration::ZERO,
            bytes_in_window: 0,
            pending_since: None,
            on_starved,
        }
    }
}

impl<S, E> Stream for StarvedReadStream<S>
where
    S: Stream<Item = Result<Bytes, E>> + Unpin,
    E: Into<std::io::Error>,
{
    type Item = Result<Bytes, std::io::Error>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        let poll_start = Instant::now();
        if let Some(since) = this.pending_since.take() {
            this.upstream_wait += poll_start.saturating_duration_since(since);
        }

        let res = Pin::new(&mut this.inner).poll_next(cx);
        let poll_end = Instant::now();
        this.upstream_wait += poll_end.saturating_duration_since(poll_start);

        match res {
            Poll::Pending => {
                if this.upstream_wait >= this.window && this.bytes_in_window < this.min_bytes {
                    this.cooldowns.mark_starved(&this.file_key);
                    if let Some(ref cb) = this.on_starved {
                        cb(&this.file_key);
                    }
                    return Poll::Ready(Some(Err(std::io::Error::new(
                        std::io::ErrorKind::TimedOut,
                        "upstream read starved (<1 MiB in 30s upstream wait)",
                    ))));
                }
                this.pending_since = Some(poll_end);
                Poll::Pending
            }
            Poll::Ready(Some(Ok(chunk))) => {
                this.bytes_in_window += chunk.len() as u64;
                if this.upstream_wait >= this.window {
                    if this.bytes_in_window < this.min_bytes {
                        this.cooldowns.mark_starved(&this.file_key);
                        if let Some(ref cb) = this.on_starved {
                            cb(&this.file_key);
                        }
                        return Poll::Ready(Some(Err(std::io::Error::new(
                            std::io::ErrorKind::TimedOut,
                            "upstream read starved (<1 MiB in 30s upstream wait)",
                        ))));
                    }
                    this.upstream_wait = Duration::ZERO;
                    this.bytes_in_window = 0;
                }
                Poll::Ready(Some(Ok(chunk)))
            }
            Poll::Ready(Some(Err(e))) => Poll::Ready(Some(Err(e.into()))),
            Poll::Ready(None) => Poll::Ready(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use futures_util::StreamExt;

    #[tokio::test]
    async fn starved_stream_triggers_cooldown_when_upstream_too_slow() {
        let cooldowns = CooldownRegistry::default();
        let slow = futures_util::stream::unfold(0u8, |state| async move {
            tokio::time::sleep(Duration::from_millis(40)).await;
            if state < 5 {
                Some((
                    Ok::<Bytes, std::io::Error>(Bytes::from_static(b"tiny")),
                    state + 1,
                ))
            } else {
                None
            }
        });
        let mut watched = StarvedReadStream::with_limits(
            Box::pin(slow),
            "file-1".into(),
            cooldowns.clone(),
            Duration::from_millis(60),
            1024,
            None,
        );
        let mut saw_err = false;
        while let Some(item) = watched.next().await {
            if item.is_err() {
                saw_err = true;
                break;
            }
        }
        assert!(saw_err);
        assert!(cooldowns.remaining_secs("file-1").is_some());
    }

    #[tokio::test]
    async fn paused_client_does_not_trip_starved_watchdog() {
        let cooldowns = CooldownRegistry::default();
        let fast = futures_util::stream::iter(vec![
            Ok::<Bytes, std::io::Error>(Bytes::from(vec![0u8; 512])),
            Ok(Bytes::from(vec![1u8; 512])),
        ]);
        let mut watched = StarvedReadStream::with_limits(
            Box::pin(fast),
            "file-2".into(),
            cooldowns.clone(),
            Duration::from_millis(50),
            1024,
            None,
        );
        let first = watched.next().await.unwrap().unwrap();
        assert_eq!(first.len(), 512);
        tokio::time::sleep(Duration::from_millis(80)).await;
        let second = watched.next().await.unwrap().unwrap();
        assert_eq!(second.len(), 512);
        assert!(cooldowns.remaining_secs("file-2").is_none());
    }
}
