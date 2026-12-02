use std::fmt::{self, Debug, Write as _};
use std::fs::File;
use std::io::{self, Write};
use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use tracing::field::{Field, Visit};
use tracing::span::Attributes;
use tracing::{Event, Id, Subscriber};
use tracing_subscriber::layer::{Context, Layer};
use tracing_subscriber::registry::LookupSpan;

struct DbName(String);

#[derive(Default)]
struct SpanFields {
    db: Option<String>,
}

impl Visit for SpanFields {
    fn record_str(&mut self, field: &Field, value: &str) {
        if field.name() == "db" {
            self.db = Some(value.to_owned());
        }
    }

    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if field.name() == "db" && self.db.is_none() {
            self.db = Some(format!("{value:?}"));
        }
    }
}

#[derive(Default)]
struct Message(String);

impl Visit for Message {
    fn record_debug(&mut self, field: &Field, value: &dyn Debug) {
        if field.name() == "message" {
            let _ = write!(self.0, "{value:?}");
        }
    }
}

/// A [`tracing_subscriber`] layer that writes the events of one database to its `LOG` file, one
/// line each, in LevelDB's format: `YYYY/MM/DD-HH:MM:SS.ffffff message`. Create it with
/// [`log_file`].
pub struct LogFile {
    db: String,
    file: File,
}

impl fmt::Debug for LogFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LogFile")
            .field("db", &self.db)
            .finish_non_exhaustive()
    }
}

/// Returns a layer that writes the events of the database in the directory `path` to
/// `<path>/LOG`, after renaming a previous `LOG` to `LOG.old`.
///
/// The layer only records events inside the `leveldb` span whose `db` field is `path` as
/// [`Path::display`] prints it, which is what [`Db::open`](crate::Db::open) uses as the label
/// unless [`Options::label`](leveldb::Options::label) names another. Install it with
/// `tracing_subscriber::registry().with(log_file(path)?)`.
///
/// # Errors
///
/// Fails if the `LOG` file cannot be created.
pub fn log_file(path: impl AsRef<Path>) -> io::Result<LogFile> {
    let dir = path.as_ref();
    let current = dir.join("LOG");
    let _ = std::fs::rename(&current, dir.join("LOG.old"));
    Ok(LogFile {
        db: dir.display().to_string(),
        file: File::create(current)?,
    })
}

impl<S> Layer<S> for LogFile
where
    S: Subscriber + for<'a> LookupSpan<'a>,
{
    fn on_new_span(&self, attrs: &Attributes<'_>, id: &Id, ctx: Context<'_, S>) {
        let mut fields = SpanFields::default();
        attrs.record(&mut fields);
        if let (Some(db), Some(span)) = (fields.db, ctx.span(id)) {
            span.extensions_mut().insert(DbName(db));
        }
    }

    fn on_event(&self, event: &Event<'_>, ctx: Context<'_, S>) {
        let Some(scope) = ctx.event_scope(event) else {
            return;
        };
        let ours = scope.from_root().any(|span| {
            span.extensions()
                .get::<DbName>()
                .is_some_and(|db| db.0 == self.db)
        });
        if !ours {
            return;
        }
        let mut message = Message::default();
        event.record(&mut message);
        let mut line = timestamp();
        line.push(' ');
        line.push_str(&message.0);
        line.push('\n');
        let _ = (&self.file).write_all(line.as_bytes());
    }
}

fn timestamp() -> String {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default();
    let secs = now.as_secs();
    let (year, month, day) = civil_from_days(secs / 86400);
    let day_secs = secs % 86400;
    format!(
        "{year:04}/{month:02}/{day:02}-{:02}:{:02}:{:02}.{:06}",
        day_secs / 3600,
        (day_secs % 3600) / 60,
        day_secs % 60,
        now.subsec_micros()
    )
}

fn civil_from_days(days: u64) -> (u64, u64, u64) {
    let z = days + 719_468;
    let era = z / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + u64::from(month <= 2);
    (year, month, day)
}
