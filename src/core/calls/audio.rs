//! PCM framing for call audio: raw s16le mono 16 kHz bytes in, fixed 60 ms frames out.
//!
//! The WebSocket side sends and receives frames of any length; the WhatsApp media engine
//! takes exactly [`FRAME_SAMPLES`] samples per frame, one every [`FRAME_DURATION`].

use std::collections::VecDeque;
use std::time::Duration;

/// Sample rate of call audio on both sides of the relay.
pub const SAMPLE_RATE: u32 = 16_000;
/// One frame is 60 ms at 16 kHz.
pub const FRAME_SAMPLES: usize = 960;
/// Wall-clock length of one frame.
pub const FRAME_DURATION: Duration = Duration::from_millis(60);
/// Upper bound on queued outgoing audio (2 minutes). Anything past it is dropped so a client
/// that streams faster than real time cannot grow memory without bound.
pub const MAX_QUEUED_SAMPLES: usize = SAMPLE_RATE as usize * 120;

/// Outgoing (agent → caller) audio queue.
///
/// Accepts PCM bytes of any length, including chunks that split a sample in half, and hands out
/// fixed frames. When the queue is empty it hands out silence, so the call never stalls. A partial
/// tail shorter than one frame is held for one tick to give the next chunk a chance to complete
/// it, then flushed padded with silence.
#[derive(Debug, Default)]
pub struct OutgoingQueue {
    samples: VecDeque<i16>,
    pending_byte: Option<u8>,
    partial_held: bool,
    dropped_samples: u64,
}

impl OutgoingQueue {
    pub fn new() -> Self {
        Self::default()
    }

    /// Append raw s16le bytes. An odd trailing byte is kept and joined with the next chunk.
    pub fn push_pcm_bytes(&mut self, bytes: &[u8]) {
        let mut rest = bytes;
        if let Some(low) = self.pending_byte.take() {
            match rest.split_first() {
                Some((high, tail)) => {
                    self.push_sample(i16::from_le_bytes([low, *high]));
                    rest = tail;
                }
                None => {
                    self.pending_byte = Some(low);
                    return;
                }
            }
        }
        let (pairs, remainder) = rest.as_chunks::<2>();
        for pair in pairs {
            self.push_sample(i16::from_le_bytes(*pair));
        }
        if let [last] = remainder {
            self.pending_byte = Some(*last);
        }
    }

    fn push_sample(&mut self, sample: i16) {
        if self.samples.len() >= MAX_QUEUED_SAMPLES {
            self.dropped_samples += 1;
            return;
        }
        self.samples.push_back(sample);
    }

    /// Drop everything queued, including a half sample (barge-in).
    pub fn clear(&mut self) {
        self.samples.clear();
        self.pending_byte = None;
        self.partial_held = false;
    }

    /// Samples waiting to be played.
    pub fn queued_samples(&self) -> usize {
        self.samples.len()
    }

    /// Samples dropped because the queue was full.
    pub fn dropped_samples(&self) -> u64 {
        self.dropped_samples
    }

    /// The next frame to play: queued audio when there is a whole frame, a padded partial frame
    /// once it has waited one tick, and silence otherwise. Always exactly [`FRAME_SAMPLES`] long.
    pub fn next_frame(&mut self) -> Vec<i16> {
        let queued = self.samples.len();
        if queued >= FRAME_SAMPLES {
            self.partial_held = false;
            return self.samples.drain(..FRAME_SAMPLES).collect();
        }
        if queued == 0 {
            self.partial_held = false;
            return silence();
        }
        if !self.partial_held {
            self.partial_held = true;
            return silence();
        }
        self.partial_held = false;
        let mut frame: Vec<i16> = self.samples.drain(..).collect();
        frame.resize(FRAME_SAMPLES, 0);
        frame
    }
}

/// One frame of silence.
pub fn silence() -> Vec<i16> {
    vec![0; FRAME_SAMPLES]
}

/// Encode samples as raw s16le bytes.
pub fn samples_to_pcm_bytes(samples: &[i16]) -> Vec<u8> {
    samples.iter().flat_map(|s| s.to_le_bytes()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn bytes_of(samples: &[i16]) -> Vec<u8> {
        samples_to_pcm_bytes(samples)
    }

    #[test]
    fn empty_queue_yields_silence_frames() {
        let mut q = OutgoingQueue::new();
        let frame = q.next_frame();
        assert_eq!(frame.len(), FRAME_SAMPLES);
        assert!(frame.iter().all(|s| *s == 0));
    }

    #[test]
    fn rechunks_arbitrary_lengths_into_frames_in_order() {
        let mut q = OutgoingQueue::new();
        let samples: Vec<i16> = (0..(FRAME_SAMPLES as i16 * 2 + 10)).collect();
        // Feed in uneven chunks that do not align with frames or samples.
        let bytes = bytes_of(&samples);
        for chunk in bytes.chunks(333) {
            q.push_pcm_bytes(chunk);
        }
        assert_eq!(q.queued_samples(), samples.len());
        let first = q.next_frame();
        let second = q.next_frame();
        assert_eq!(first, samples[..FRAME_SAMPLES]);
        assert_eq!(second, samples[FRAME_SAMPLES..FRAME_SAMPLES * 2]);
        assert_eq!(q.queued_samples(), 10);
    }

    #[test]
    fn odd_byte_split_is_joined_with_next_chunk() {
        let mut q = OutgoingQueue::new();
        let bytes = bytes_of(&[0x1234, -2]);
        q.push_pcm_bytes(&bytes[..1]);
        assert_eq!(q.queued_samples(), 0);
        q.push_pcm_bytes(&[]);
        assert_eq!(q.queued_samples(), 0);
        q.push_pcm_bytes(&bytes[1..3]);
        assert_eq!(q.queued_samples(), 1);
        q.push_pcm_bytes(&bytes[3..]);
        assert_eq!(q.queued_samples(), 2);
        assert_eq!(
            &q.samples.iter().copied().collect::<Vec<_>>(),
            &[0x1234, -2]
        );
    }

    #[test]
    fn partial_tail_waits_one_tick_then_flushes_padded() {
        let mut q = OutgoingQueue::new();
        q.push_pcm_bytes(&bytes_of(&[7; 100]));
        let held = q.next_frame();
        assert!(held.iter().all(|s| *s == 0), "first tick holds the partial");
        assert_eq!(q.queued_samples(), 100);
        let flushed = q.next_frame();
        assert_eq!(flushed.len(), FRAME_SAMPLES);
        assert!(flushed[..100].iter().all(|s| *s == 7));
        assert!(flushed[100..].iter().all(|s| *s == 0));
        assert_eq!(q.queued_samples(), 0);
    }

    #[test]
    fn partial_tail_completed_before_next_tick_plays_seamlessly() {
        let mut q = OutgoingQueue::new();
        q.push_pcm_bytes(&bytes_of(&[1; 500]));
        let _ = q.next_frame();
        q.push_pcm_bytes(&bytes_of(&[2; 500]));
        let frame = q.next_frame();
        assert!(frame[..500].iter().all(|s| *s == 1));
        assert!(frame[500..].iter().all(|s| *s == 2));
        assert_eq!(q.queued_samples(), 40);
    }

    #[test]
    fn clear_drops_queued_audio_and_half_sample() {
        let mut q = OutgoingQueue::new();
        q.push_pcm_bytes(&bytes_of(&[5; 3000]));
        q.push_pcm_bytes(&[0xAA]);
        q.clear();
        assert_eq!(q.queued_samples(), 0);
        assert!(q.next_frame().iter().all(|s| *s == 0));
        // The dropped half sample must not pair with new audio.
        q.push_pcm_bytes(&bytes_of(&[9; FRAME_SAMPLES]));
        assert!(q.next_frame().iter().all(|s| *s == 9));
    }

    #[test]
    fn queue_is_bounded() {
        let mut q = OutgoingQueue::new();
        q.push_pcm_bytes(&vec![0u8; (MAX_QUEUED_SAMPLES + 50) * 2]);
        assert_eq!(q.queued_samples(), MAX_QUEUED_SAMPLES);
        assert_eq!(q.dropped_samples(), 50);
    }

    #[test]
    fn samples_round_trip_through_bytes() {
        let samples = [i16::MIN, -1, 0, 1, i16::MAX];
        let mut q = OutgoingQueue::new();
        q.push_pcm_bytes(&samples_to_pcm_bytes(&samples));
        assert_eq!(&q.samples.iter().copied().collect::<Vec<_>>(), &samples);
    }
}
