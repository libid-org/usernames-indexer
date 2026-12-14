//! A `tracing` log a suite reads back.

use std::{
    io,
    sync::{
        Arc,
        Mutex,
    },
};

use tracing::{
    Level,
    Subscriber,
};

/// Every line a subscriber writes, kept to read back.
///
/// tracing caches each callsite's interest per process: a callsite another
/// test's thread registers while a test installs this log's subscriber can
/// keep the interest it computed without it. A suite reads a line only from
/// a callsite no other test of its binary reaches, or holds one test.
#[derive(Clone, Default)]
pub struct Log(Arc<Mutex<Vec<u8>>>);

impl Log {
    /// A subscriber writing each event at `level` or more severe into this
    /// log, without colour.
    pub fn subscriber(&self, level: Level) -> impl Subscriber + Send + Sync + 'static {
        let writer = self.clone();
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_max_level(level)
            .with_writer(move || writer.clone())
            .finish()
    }

    /// The lines written so far.
    pub fn text(&self) -> String {
        String::from_utf8(self.0.lock().expect("the log").clone()).expect("UTF-8 lines")
    }
}

impl io::Write for Log {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.0.lock().expect("the log").extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}
