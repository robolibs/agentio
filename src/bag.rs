//! Record and replay topics. A bag is a file of timestamped frames: each
//! frame keeps a sample's topic, wire type hash, little-endian header bytes
//! and payload, so a typed publisher can put it back on the bus exactly as
//! it was received.

use datapod::LeWireHeader;
use peerbus::{NodeSample, Publisher, Subscriber, wire_type_hash};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::fs::File;
use std::io::{BufReader, BufWriter, Read, Write};
use std::path::Path;
use std::time::{Duration, Instant};

use crate::agent::{Agent, ClientOptions, Follow, Pod, PrefixSubscriber, Registered};
use crate::error::{Error, Result};

const MAGIC: &[u8; 8] = b"AGIOBAG\0";
const VERSION: u32 = 1;
/// Largest encoded frame a reader accepts.
pub const MAX_FRAME_BYTES: usize = 256 * 1024 * 1024;
/// Pause between polls of the recorded subscriptions.
const POLL_SLICE: Duration = Duration::from_millis(1);

/// One recorded sample.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BagFrame {
    /// Time since the recording started.
    pub at: Duration,
    /// Topic the sample arrived on.
    pub topic: String,
    /// Wire type hash of the sample's type.
    pub type_hash: u64,
    /// The sample's header in little-endian wire form.
    pub header: Vec<u8>,
    /// The sample's payload bytes.
    pub payload: Vec<u8>,
}

impl BagFrame {
    /// A frame for a typed sample taken `at` into a recording.
    pub fn from_sample<T: Pod>(topic: &str, at: Duration, sample: &NodeSample<T>) -> Self {
        let mut header = Vec::with_capacity(<T::Header as LeWireHeader>::LE_WIRE_SIZE);
        sample.header().write_le(&mut header);
        Self {
            at,
            topic: topic.to_string(),
            type_hash: wire_type_hash::<T>(),
            header,
            payload: sample.payload().to_vec(),
        }
    }
}

/// Appends frames to a bag file.
pub struct BagWriter {
    file: BufWriter<File>,
    started: Instant,
    frames: u64,
}

impl BagWriter {
    /// Create or truncate a bag file; frame times count from now.
    pub fn create(path: impl AsRef<Path>) -> Result<Self> {
        let mut file = BufWriter::new(File::create(path)?);
        file.write_all(MAGIC)?;
        file.write_all(&VERSION.to_le_bytes())?;
        Ok(Self {
            file,
            started: Instant::now(),
            frames: 0,
        })
    }

    /// Time since the bag was created.
    pub fn elapsed(&self) -> Duration {
        self.started.elapsed()
    }

    /// Append one frame.
    pub fn write_frame(&mut self, frame: &BagFrame) -> Result<()> {
        let bytes = postcard::to_stdvec(frame)?;
        let length = u32::try_from(bytes.len()).map_err(|_| Error::BatchTooLarge {
            actual: bytes.len(),
            maximum: u32::MAX as usize,
        })?;
        self.file.write_all(&length.to_le_bytes())?;
        self.file.write_all(&bytes)?;
        self.frames += 1;
        Ok(())
    }

    /// Append a typed sample, stamped with the time since creation.
    pub fn write<T: Pod>(&mut self, topic: &str, sample: &NodeSample<T>) -> Result<()> {
        let frame = BagFrame::from_sample(topic, self.elapsed(), sample);
        self.write_frame(&frame)
    }

    /// Frames written so far.
    pub fn frames(&self) -> u64 {
        self.frames
    }

    /// Flush buffered frames to the file.
    pub fn flush(&mut self) -> Result<()> {
        Ok(self.file.flush()?)
    }
}

/// Reads frames from a bag file in recorded order.
pub struct BagReader {
    file: BufReader<File>,
}

impl BagReader {
    /// Open a bag file and check its header.
    pub fn open(path: impl AsRef<Path>) -> Result<Self> {
        let mut file = BufReader::new(File::open(path)?);
        let mut magic = [0u8; 8];
        file.read_exact(&mut magic)?;
        let mut version = [0u8; 4];
        file.read_exact(&mut version)?;
        if &magic != MAGIC || u32::from_le_bytes(version) != VERSION {
            return Err(Error::Format(
                "not an agentio bag of a known version".to_string(),
            ));
        }
        Ok(Self { file })
    }

    /// The next frame, `None` at the end of the file.
    pub fn next_frame(&mut self) -> Result<Option<BagFrame>> {
        let mut length = [0u8; 4];
        match self.file.read_exact(&mut length) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
            Err(error) => return Err(error.into()),
        }
        let length = u32::from_le_bytes(length) as usize;
        if length > MAX_FRAME_BYTES {
            return Err(Error::BatchTooLarge {
                actual: length,
                maximum: MAX_FRAME_BYTES,
            });
        }
        let mut bytes = vec![0u8; length];
        self.file.read_exact(&mut bytes)?;
        Ok(Some(postcard::from_bytes(&bytes)?))
    }

    /// The distinct `(topic, type_hash)` pairs of a bag, in first-seen order.
    pub fn topics(path: impl AsRef<Path>) -> Result<Vec<(String, u64)>> {
        let mut reader = Self::open(path)?;
        let mut seen = Vec::new();
        while let Some(frame) = reader.next_frame()? {
            let key = (frame.topic, frame.type_hash);
            if !seen.contains(&key) {
                seen.push(key);
            }
        }
        Ok(seen)
    }
}

impl Iterator for BagReader {
    type Item = Result<BagFrame>;

    fn next(&mut self) -> Option<Self::Item> {
        self.next_frame().transpose()
    }
}

/// One recorded subscription, drained into the bag on every poll.
trait Source {
    fn drain(&mut self, writer: &mut BagWriter) -> Result<usize>;
    fn dropped(&self) -> u64;
}

struct TopicSource<T: Pod> {
    topic: String,
    follow: Follow<Subscriber<T>>,
}

impl<T: Pod> Source for TopicSource<T> {
    fn drain(&mut self, writer: &mut BagWriter) -> Result<usize> {
        let mut written = 0;
        while let Some(sample) = self.follow.take()? {
            writer.write(&self.topic, &sample)?;
            written += 1;
        }
        Ok(written)
    }

    fn dropped(&self) -> u64 {
        self.follow.dropped()
    }
}

struct PrefixSource<T: Pod> {
    subscriber: PrefixSubscriber<T>,
}

impl<T: Pod> Source for PrefixSource<T> {
    fn drain(&mut self, writer: &mut BagWriter) -> Result<usize> {
        let mut written = 0;
        while let Some((topic, sample)) = self.subscriber.take()? {
            writer.write(&topic, &sample)?;
            written += 1;
        }
        Ok(written)
    }

    fn dropped(&self) -> u64 {
        self.subscriber.dropped()
    }
}

/// Records typed topics of an agent's composition into a bag.
pub struct Recorder {
    agent: Agent,
    writer: BagWriter,
    sources: Vec<Box<dyn Source>>,
}

impl Recorder {
    /// Start a bag at `path` for topics reached through `agent`.
    pub fn create(agent: &Agent, path: impl AsRef<Path>) -> Result<Self> {
        Ok(Self {
            agent: agent.clone(),
            writer: BagWriter::create(path)?,
            sources: Vec::new(),
        })
    }

    /// Record one topic of type `T`, following its owner across changes.
    pub fn record<T: Pod>(&mut self, topic: &str) -> Result<()> {
        let follow = self
            .agent
            .subscribe_follow::<T>(topic, ClientOptions::new())?;
        self.sources.push(Box::new(TopicSource {
            topic: follow.topic().to_string(),
            follow,
        }));
        Ok(())
    }

    /// Record every topic of type `T` under `prefix`, as they come and go.
    pub fn record_prefix<T: Pod>(&mut self, prefix: &str) -> Result<()> {
        let subscriber = self
            .agent
            .subscribe_prefix::<T>(prefix, ClientOptions::new())?;
        self.sources.push(Box::new(PrefixSource { subscriber }));
        Ok(())
    }

    /// Write every queued sample of every source; returns how many were written.
    pub fn poll(&mut self) -> Result<usize> {
        let mut written = 0;
        for source in &mut self.sources {
            written += source.drain(&mut self.writer)?;
        }
        Ok(written)
    }

    /// Poll for `duration`, then flush; returns the frames written meanwhile.
    pub fn run_for(&mut self, duration: Duration) -> Result<u64> {
        let before = self.writer.frames();
        let deadline = Instant::now() + duration;
        while Instant::now() < deadline {
            if self.poll()? == 0 {
                std::thread::sleep(POLL_SLICE);
            }
        }
        self.writer.flush()?;
        Ok(self.writer.frames() - before)
    }

    /// Frames written so far.
    pub fn frames(&self) -> u64 {
        self.writer.frames()
    }

    /// Samples the recorded topics' owners overwrote before they were recorded.
    pub fn dropped(&self) -> u64 {
        self.sources.iter().map(|source| source.dropped()).sum()
    }

    /// Flush the bag and return the total frame count.
    pub fn finish(mut self) -> Result<u64> {
        self.poll()?;
        self.writer.flush()?;
        Ok(self.writer.frames())
    }
}

/// One typed publisher frames are replayed through.
trait Sink {
    fn publish(&mut self, frame: &BagFrame) -> Result<()>;
}

struct TopicSink<T: Pod> {
    publisher: Registered<Publisher<T>>,
}

impl<T: Pod> Sink for TopicSink<T> {
    fn publish(&mut self, frame: &BagFrame) -> Result<()> {
        let mut loan = self.publisher.loan(frame.payload.len())?;
        *loan.header_mut() = <T::Header as LeWireHeader>::read_le(&frame.header)?;
        loan.payload_mut().copy_from_slice(&frame.payload);
        self.publisher.publish(loan)?;
        Ok(())
    }
}

/// Replays bag frames through publishers this agent hosts.
pub struct Player {
    agent: Agent,
    sinks: HashMap<(String, u64), Box<dyn Sink>>,
    skipped: u64,
}

impl Player {
    /// A player hosting its publishers on `agent`.
    pub fn new(agent: &Agent) -> Self {
        Self {
            agent: agent.clone(),
            sinks: HashMap::new(),
            skipped: 0,
        }
    }

    /// Host a publisher of type `T` for the bag's frames on `topic`.
    pub fn publish<T: Pod>(&mut self, topic: &str) -> Result<()> {
        let publisher = self.agent.publish::<T>(topic)?;
        let key = (publisher.entry().topic().to_string(), wire_type_hash::<T>());
        self.sinks.insert(key, Box::new(TopicSink { publisher }));
        Ok(())
    }

    /// Host a publisher of type `T` for every topic in the bag recorded with `T`'s type hash.
    pub fn publish_all<T: Pod>(&mut self, path: impl AsRef<Path>) -> Result<usize> {
        let hash = wire_type_hash::<T>();
        let mut hosted = 0;
        for (topic, _) in BagReader::topics(path)?
            .into_iter()
            .filter(|(_, type_hash)| *type_hash == hash)
        {
            self.publish::<T>(&topic)?;
            hosted += 1;
        }
        Ok(hosted)
    }

    /// Frames skipped because no publisher was hosted for their topic and type.
    pub fn skipped(&self) -> u64 {
        self.skipped
    }

    /// Replay `reader` at `speed` times the recorded rate (`0` or less
    /// replays as fast as possible); returns the frames published.
    pub fn play(&mut self, reader: BagReader, speed: f64) -> Result<u64> {
        let started = Instant::now();
        let mut published = 0;
        for frame in reader {
            let frame = frame?;
            if speed > 0.0 {
                let due = frame.at.div_f64(speed);
                if let Some(wait) = due.checked_sub(started.elapsed()) {
                    std::thread::sleep(wait);
                }
            }
            match self.sinks.get_mut(&(frame.topic.clone(), frame.type_hash)) {
                Some(sink) => {
                    sink.publish(&frame)?;
                    published += 1;
                }
                None => self.skipped += 1,
            }
        }
        Ok(published)
    }
}
