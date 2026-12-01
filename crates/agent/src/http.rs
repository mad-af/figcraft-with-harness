//! Blocking HTTP for the provider adapters: rustls, no async runtime (the shape `figcraft-mcp`
//! and `collab-net` already use).

use std::io::{BufRead, BufReader};
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use serde_json::Value;

pub struct Http {
    agent: ureq::Agent,
}

/// A response whose body is still being read (the SSE stream of a model answer).
pub struct Reply {
    pub status: u16,
    pub body: Box<dyn BufRead + Send>,
}

impl Http {
    pub fn new() -> Self {
        let config = ureq::Agent::config_builder()
            // A streamed answer can run for minutes: no whole-request deadline, but a stuck
            // connection is caught by the per-read limit.
            .timeout_global(None)
            .timeout_connect(Some(Duration::from_secs(20)))
            .timeout_recv_response(Some(Duration::from_secs(120)))
            .timeout_per_read(Some(Duration::from_secs(300)))
            // A 4xx carries the provider's message: read it, don't turn it into a bare error.
            .http_status_as_error(false)
            .build();
        Self { agent: config.new_agent() }
    }

    fn send(&self, request: ureq::RequestBuilder<ureq::typestate::WithBody>, headers: &[(&str, String)], body: &Value) -> Result<Reply, String> {
        let mut request = request;
        for (name, value) in headers {
            request = request.header(*name, value.clone());
        }
        let response = request.send_json(body).map_err(network)?;
        let status = response.status().as_u16();
        let body = Box::new(BufReader::new(response.into_body().into_reader()));
        Ok(Reply { status, body })
    }

    /// POST JSON and stream the answer back.
    pub fn post(&self, url: &str, headers: &[(&str, String)], body: &Value) -> Result<Reply, String> {
        self.send(self.agent.post(url), headers, body)
    }

    /// [`post`](Self::post) on a worker thread, waiting for the answer's headers (and a failed
    /// answer's message) while watching `cancel`: Stop returns `Err("stopped")` at once instead of
    /// waiting for the network. A successful reply comes back with its body still to read.
    pub fn post_cancellable(&self, url: &str, headers: &[(&str, String)], body: &Value, cancel: &AtomicBool) -> Result<Reply, String> {
        let (tx, rx) = std::sync::mpsc::channel();
        let agent = self.agent.clone();
        let (url, body) = (url.to_string(), body.clone());
        let headers: Vec<(String, String)> = headers.iter().map(|(k, v)| (k.to_string(), v.clone())).collect();
        std::thread::Builder::new()
            .name("figcraft-agent-http".into())
            .spawn(move || {
                let http = Http { agent };
                let named: Vec<(&str, String)> = headers.iter().map(|(k, v)| (k.as_str(), v.clone())).collect();
                let reply = http.post(&url, &named, &body).and_then(|r| if r.status >= 400 { Err(read_error(r.status, r.body)) } else { Ok(r) });
                let _ = tx.send(reply);
            })
            .map_err(|e| format!("can't start the request: {e}"))?;
        loop {
            if cancel.load(Ordering::Relaxed) {
                return Err("stopped".to_string());
            }
            match rx.recv_timeout(Duration::from_millis(100)) {
                Ok(reply) => return reply,
                Err(std::sync::mpsc::RecvTimeoutError::Timeout) => {}
                Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => return Err("the request ended without an answer".into()),
            }
        }
    }

    /// GET JSON (model lists), with the response body read whole.
    pub fn get_json(&self, url: &str, headers: &[(&str, String)]) -> Result<Value, String> {
        let mut request = self.agent.get(url);
        for (name, value) in headers {
            request = request.header(*name, value.clone());
        }
        let response = request.call().map_err(network)?;
        let status = response.status().as_u16();
        let mut body = response.into_body();
        let text = body.read_to_string().map_err(|e| format!("reading the answer failed: {e}"))?;
        if status >= 400 {
            return Err(status_message(status, &text));
        }
        serde_json::from_str(&text).map_err(|e| format!("the endpoint sent something that is not JSON: {e}"))
    }
}

impl Default for Http {
    fn default() -> Self {
        Self::new()
    }
}

fn network(e: ureq::Error) -> String {
    match e {
        ureq::Error::Timeout(t) => format!("the endpoint did not answer in time ({t})"),
        ureq::Error::StatusCode(code) => format!("the endpoint answered {code}"),
        ureq::Error::Io(e) => format!("network error: {e}"),
        other => format!("request failed: {other}"),
    }
}

/// The provider's own error message when it sent one, else the status and the start of the body.
pub fn status_message(status: u16, body: &str) -> String {
    if let Ok(v) = serde_json::from_str::<Value>(body)
        && let Some(m) = v.get("error").and_then(|e| e.get("message")).and_then(Value::as_str)
    {
        return format!("{status}: {m}");
    }
    let head: String = body.chars().take(400).collect();
    format!("{status}: {}", head.trim())
}

/// The whole body of a failed reply, for its message.
pub fn read_error(status: u16, body: Box<dyn BufRead + Send>) -> String {
    use std::io::Read as _;
    let mut text = String::new();
    let _ = body.take(64 * 1024).read_to_string(&mut text);
    status_message(status, &text)
}
