//! A Server-Sent Events reader: the provider streams one JSON object per `data:` line, ended by a
//! blank line. Hand-written because the crate has no async runtime.

use std::io::{BufRead, Read};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::mpsc::{Receiver, sync_channel};

/// The longest line read from a stream; a provider sending more without a newline is refused.
pub const MAX_LINE: usize = 1024 * 1024;
/// The most data one event may join.
pub const MAX_EVENT: usize = 16 * 1024 * 1024;

/// One event: its `event:` name when the stream set one, and its joined `data:` lines.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Event {
    pub name: String,
    pub data: String,
}

pub struct Sse<R: BufRead> {
    reader: R,
    /// Set when nobody reads the events any more: the reader gives up at its next line, keep-alive
    /// comments included.
    stop: Option<Arc<AtomicBool>>,
}

impl<R: BufRead> Sse<R> {
    pub fn new(reader: R) -> Self {
        Self { reader, stop: None }
    }

    /// One line, at most [`MAX_LINE`] long; `None` at the end of the stream.
    fn line(&mut self) -> Result<Option<String>, String> {
        if self.stop.as_ref().is_some_and(|s| s.load(Ordering::Relaxed)) {
            return Err("stopped".to_string());
        }
        let mut bytes = Vec::new();
        let read =
            (&mut self.reader).take(MAX_LINE as u64 + 1).read_until(b'\n', &mut bytes).map_err(|e| format!("reading the stream failed: {e}"))?;
        if read == 0 {
            return Ok(None);
        }
        if bytes.len() > MAX_LINE && bytes.last() != Some(&b'\n') {
            return Err(format!("the stream sent a line longer than {MAX_LINE} bytes"));
        }
        Ok(Some(String::from_utf8_lossy(&bytes).into_owned()))
    }

    /// The next event, `None` at the end of the stream.
    pub fn next_event(&mut self) -> Result<Option<Event>, String> {
        let mut name = String::new();
        let mut data: Vec<String> = Vec::new();
        let mut size = 0usize;
        loop {
            let Some(line) = self.line()? else {
                return Ok(if data.is_empty() && name.is_empty() { None } else { Some(Event { name, data: data.join("\n") }) });
            };
            let line = line.trim_end_matches(['\n', '\r']);
            if line.is_empty() {
                if data.is_empty() && name.is_empty() {
                    continue;
                }
                return Ok(Some(Event { name, data: data.join("\n") }));
            }
            if line.starts_with(':') {
                continue;
            }
            if let Some(rest) = line.strip_prefix("event:") {
                name = rest.trim().to_string();
            } else if let Some(rest) = line.strip_prefix("data:") {
                let part = rest.strip_prefix(' ').unwrap_or(rest);
                size = size.saturating_add(part.len() + 1);
                if size > MAX_EVENT {
                    return Err(format!("the stream sent an event larger than {MAX_EVENT} bytes"));
                }
                data.push(part.to_string());
            }
            // Other fields (`id:`, `retry:`) are not used by either dialect.
        }
    }
}

/// The events of a stream read on its own thread. Dropping it tells the reader to stop: it gives up
/// at its next line (a read already blocked ends at the connection's per-read time limit), and the
/// response goes with it.
pub struct Events {
    rx: Receiver<Result<Event, String>>,
    stop: Arc<AtomicBool>,
}

impl Drop for Events {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
    }
}

/// Read the stream's events on their own thread, so the caller can stop waiting at any moment
/// (Stop) without depending on the network to answer. The thread ends at the end of the stream,
/// on an error, or once the [`Events`] are dropped.
pub fn spawn_events(body: Box<dyn BufRead + Send>) -> Events {
    let (tx, rx) = sync_channel(64);
    let stop = Arc::new(AtomicBool::new(false));
    let reader_stop = stop.clone();
    let spawned = std::thread::Builder::new().name("figcraft-agent-sse".into()).spawn(move || {
        let mut sse = Sse { reader: body, stop: Some(reader_stop) };
        loop {
            match sse.next_event() {
                Ok(Some(e)) => {
                    if tx.send(Ok(e)).is_err() {
                        return;
                    }
                }
                Ok(None) => return,
                Err(e) => {
                    let _ = tx.send(Err(e));
                    return;
                }
            }
        }
    });
    if let Err(e) = spawned {
        let (tx, rx) = sync_channel(1);
        let _ = tx.send(Err(format!("can't read the answer: {e}")));
        return Events { rx, stop };
    }
    Events { rx, stop }
}

/// The next event from [`spawn_events`], checking `cancel` while waiting: `Err("stopped")` when it
/// is set, `Ok(None)` at the end of the stream.
pub fn next(events: &Events, cancel: &AtomicBool) -> Result<Option<Event>, String> {
    use std::sync::mpsc::RecvTimeoutError;
    loop {
        if cancel.load(Ordering::Relaxed) {
            return Err("stopped".to_string());
        }
        match events.rx.recv_timeout(std::time::Duration::from_millis(100)) {
            Ok(Ok(e)) => return Ok(Some(e)),
            Ok(Err(e)) => return Err(e),
            Err(RecvTimeoutError::Timeout) => {}
            Err(RecvTimeoutError::Disconnected) => return Ok(None),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Cursor;

    #[test]
    fn events_join_data_lines_and_keep_their_name() {
        let stream = "event: text\ndata: {\"a\":1}\ndata: {\"b\":2}\n\ndata: [DONE]\n\n";
        let mut sse = Sse::new(Cursor::new(stream.as_bytes()));
        let first = sse.next_event().expect("read").expect("one event");
        assert_eq!(first.name, "text");
        assert_eq!(first.data, "{\"a\":1}\n{\"b\":2}");
        let second = sse.next_event().expect("read").expect("another");
        assert_eq!(second.name, "");
        assert_eq!(second.data, "[DONE]");
        assert!(sse.next_event().expect("read").is_none());
    }

    #[test]
    fn comments_and_windows_newlines_are_tolerated() {
        let stream = ": keep-alive\r\n\r\ndata: hi\r\n\r\n";
        let mut sse = Sse::new(Cursor::new(stream.as_bytes()));
        let e = sse.next_event().expect("read").expect("one event");
        assert_eq!(e.data, "hi");
    }

    #[test]
    fn an_unterminated_last_event_is_still_delivered() {
        let mut sse = Sse::new(Cursor::new(b"data: last".as_slice()));
        let e = sse.next_event().expect("read").expect("one event");
        assert_eq!(e.data, "last");
        assert!(sse.next_event().expect("read").is_none());
    }

    #[test]
    fn an_endless_line_is_refused_instead_of_kept() {
        let long = format!("data: {}", "x".repeat(MAX_LINE + 10));
        let mut sse = Sse::new(Cursor::new(long.into_bytes()));
        assert!(sse.next_event().is_err());
    }

    #[test]
    fn stop_ends_the_wait_without_the_stream_answering() {
        // A reader that never sends anything.
        struct Silent;
        impl std::io::Read for Silent {
            fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
                std::thread::sleep(std::time::Duration::from_secs(30));
                Ok(0)
            }
        }
        let events = spawn_events(Box::new(std::io::BufReader::new(Silent)));
        let cancel = AtomicBool::new(true);
        assert_eq!(next(&events, &cancel), Err("stopped".to_string()));
    }

    #[test]
    fn a_dropped_reader_stops_even_on_keep_alive_comments() {
        // An endless stream of keep-alive comments: no event ever ends.
        struct KeepAlive(Arc<std::sync::atomic::AtomicUsize>);
        impl std::io::Read for KeepAlive {
            fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
                self.0.fetch_add(1, Ordering::Relaxed);
                std::thread::sleep(std::time::Duration::from_millis(5));
                let line = b": ping\n";
                let n = line.len().min(buf.len());
                buf[..n].copy_from_slice(&line[..n]);
                Ok(n)
            }
        }
        let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let events = spawn_events(Box::new(std::io::BufReader::with_capacity(8, KeepAlive(reads.clone()))));
        std::thread::sleep(std::time::Duration::from_millis(50));
        drop(events);
        std::thread::sleep(std::time::Duration::from_millis(50));
        let after_stop = reads.load(Ordering::Relaxed);
        std::thread::sleep(std::time::Duration::from_millis(100));
        assert!(reads.load(Ordering::Relaxed) <= after_stop + 1, "the reader stopped reading");
    }
}
