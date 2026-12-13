use ffmpeg_next::{
    ChannelLayout, Dictionary, Packet, Rational, codec,
    decoder::{self, Video},
    encoder, filter,
    format::{
        self,
        context::{Input, Output},
    },
    frame, media, picture,
};
use tokio::sync::mpsc::{Receiver, Sender};

use std::{
    path::Path,
    sync::Arc,
    sync::atomic::{AtomicBool, Ordering},
};

use crate::{compression::domain::VideoCompressionStrategy, shared::domain::error::JobError};

enum MuxItem {
    Video(frame::Video),
    Audio(frame::Audio),
    /// Compressed audio packet forwarded verbatim from input to output
    /// in the audio passthrough path (see `mp4_compatible_audio`).
    AudioPacket(Packet),
}

impl From<tokio::sync::mpsc::error::SendError<MuxItem>> for JobError {
    fn from(_: tokio::sync::mpsc::error::SendError<MuxItem>) -> Self {
        JobError::OtherFatal("Compression channel closed unexpectedly".into())
    }
}

/// Audio codec IDs that can be muxed into MP4 without re-encoding.
pub fn mp4_compatible_audio(id: codec::Id) -> bool {
    use codec::Id;
    matches!(
        id,
        Id::AAC
            | Id::MP3
            | Id::AC3
            | Id::EAC3
            | Id::FLAC
            | Id::OPUS
            | Id::VORBIS
            | Id::PCM_S16BE
            | Id::PCM_S16LE
            | Id::PCM_S24BE
            | Id::PCM_S24LE
            | Id::PCM_S32BE
            | Id::PCM_S32LE
    )
}

fn setup_audio_filter(
    decoder: &decoder::Audio,
    encoder: &codec::encoder::audio::Encoder,
) -> Result<filter::Graph, JobError> {
    let mut graph = filter::Graph::new();

    let args = format!(
        "time_base={}:sample_rate={}:sample_fmt={}:channel_layout=0x{:x}",
        decoder.time_base(),
        decoder.rate(),
        decoder.format().name(),
        decoder.channel_layout().bits()
    );
    graph.add(
        &filter::find("abuffer").ok_or_else(|| {
            JobError::OtherFatal("abuffer filter not found on this system".into())
        })?,
        "in",
        &args,
    )?;
    graph.add(
        &filter::find("abuffersink").ok_or_else(|| {
            JobError::OtherFatal("abuffersink filter not found on this system".into())
        })?,
        "out",
        "",
    )?;

    {
        let mut out = graph
            .get("out")
            .ok_or_else(|| JobError::OtherFatal("Failed to get 'out' filter context".into()))?;
        out.set_sample_format(encoder.format());
        out.set_channel_layout(encoder.channel_layout());
        out.set_sample_rate(encoder.rate());
    }

    graph.output("in", 0)?.input("out", 0)?.parse("anull")?;
    graph.validate()?;

    if let Some(codec) = encoder.codec() {
        if !codec
            .capabilities()
            .contains(ffmpeg_next::codec::capabilities::Capabilities::VARIABLE_FRAME_SIZE)
        {
            graph
                .get("out")
                .ok_or_else(|| {
                    JobError::OtherFatal("Failed to get 'out' filter context for frame size".into())
                })?
                .sink()
                .set_frame_size(encoder.frame_size());
        }
    }

    Ok(graph)
}

pub async fn compress_video_local(
    original_name: &str,
    original_mime: &str,
    original_size: u64,
    quality: u8,
    temp_path: &str,
    strategy: &VideoCompressionStrategy,
    cancelled: Arc<AtomicBool>,
) -> Result<(String, u64, String), JobError> {
    let temp_path = temp_path.to_string();
    let original_name = original_name.to_string();
    let original_mime = original_mime.to_string();
    let strategy = strategy.clone();
    let cancelled_decode = cancelled.clone();
    let (tx, mut rx) = tokio::sync::mpsc::channel::<MuxItem>(4);

    let mut ictx = format::input(&temp_path)?;

    let (video_stream_index, video_istb, mut video_decoder) = {
        let input = ictx
            .streams()
            .best(media::Type::Video)
            .ok_or_else(|| JobError::OtherFatal("No video stream found in input".into()))?;
        let index = input.index();
        let time_base = input.time_base();
        let decoder_ctx = codec::context::Context::from_parameters(input.parameters())?;
        let decoder = decoder_ctx.decoder().video()?;

        (index, time_base, decoder)
    };

    let (audio_stream_index, audio_istb, mut audio_decoder) = {
        let input_audio = ictx.streams().best(media::Type::Audio);
        let index = input_audio.as_ref().map(|s| s.index());
        let istb = input_audio.as_ref().map(|s| s.time_base());
        let decoder = input_audio
            .map(|s| -> Result<decoder::Audio, JobError> {
                let ctx = codec::context::Context::from_parameters(s.parameters())?;
                Ok(ctx.decoder().audio()?)
            })
            .transpose()?;

        (index, istb, decoder)
    };

    // --- Video encoder setup ---
    let (encoder_id, _codec_name, crf_val) = match strategy {
        VideoCompressionStrategy::H264 => {
            let crf = ((100 - quality as u32) * 51 / 100) as i32;
            (codec::Id::H264, "libx264", crf)
        }
        VideoCompressionStrategy::H265 => {
            let crf = ((100 - quality as u32) * 51 / 100) as i32;
            (codec::Id::H265, "libx265", crf)
        }
        VideoCompressionStrategy::Av1 => {
            let crf = (((100 - quality as u32) * 63 / 100).max(15)) as i32;
            (codec::Id::AV1, "libaom-av1", crf)
        }
    };

    let output_path_str = {
        let parent = Path::new(&temp_path).parent().unwrap_or(Path::new("."));
        let output_path = parent.join(&original_name).with_extension("mp4");
        output_path.to_string_lossy().to_string()
    };

    tracing::info!(
        "Compressing video: {}, strategy: {:?}",
        output_path_str,
        strategy
    );
    let mut octx = format::output(&output_path_str)?;

    let global_header = octx.format().flags().contains(format::Flags::GLOBAL_HEADER);

    let encoder_codec = encoder::find(encoder_id)
        .ok_or_else(|| JobError::OtherFatal("Encoder not found on this system".to_string()))?;

    let supported_format = encoder_codec.video().map(|v| -> format::Pixel {
        if let Some(mut formats) = v.formats()
            && let Some(f) = formats.next()
        {
            return f;
        }
        format::Pixel::YUV420P
    })?;

    let mut video_encoder = codec::context::Context::new_with_codec(encoder_codec)
        .encoder()
        .video()?;

    video_encoder.set_height(video_decoder.height());
    video_encoder.set_width(video_decoder.width());
    video_encoder.set_aspect_ratio(video_decoder.aspect_ratio());
    video_encoder.set_format(supported_format);
    video_encoder.set_frame_rate(video_decoder.frame_rate());
    video_encoder.set_time_base(video_istb);

    if global_header {
        video_encoder.set_flags(codec::Flags::GLOBAL_HEADER);
    }

    let mut video_encoder = {
        let mut opts = Dictionary::new();
        opts.set("crf", &crf_val.to_string());
        match strategy {
            VideoCompressionStrategy::Av1 => {
                opts.set("cpu-used", "4");
            }
            _ => {
                opts.set("preset", "medium");
            }
        }
        video_encoder.open_with(opts)?
    };

    {
        let mut ost = octx.add_stream(encoder_codec)?;
        ost.set_parameters(&video_encoder);
    }

    let mut audio_encoder = None;
    let mut audio_filter = None;
    let mut audio_ost_index = None;
    let mut audio_ostb = None;
    let audio_passthrough = audio_decoder
        .as_ref()
        .map(|d| mp4_compatible_audio(d.id()))
        .unwrap_or(false);

    if let Some(ref mut audio_dec) = audio_decoder {
        if audio_passthrough {
            let input_audio_stream = audio_stream_index
                .and_then(|idx| ictx.stream(idx))
                .ok_or_else(|| {
                    JobError::OtherFatal("Missing input audio stream for passthrough".into())
                })?;
            let in_codec_id = input_audio_stream.parameters().id();
            let in_codec = encoder::find(in_codec_id).ok_or_else(|| {
                JobError::OtherFatal(format!(
                    "Codec {in_codec_id:?} not available for output muxer"
                ))
            })?;
            let mut ost = octx.add_stream(in_codec)?;
            ost.set_parameters(input_audio_stream.parameters());
            ost.set_time_base(input_audio_stream.time_base());
            audio_ost_index = Some(octx.streams().count() - 1);
        } else {
            let aac_codec = encoder::find(codec::Id::AAC).ok_or_else(|| {
                JobError::OtherFatal("AAC encoder not found on this system".to_string())
            })?;
            let aac_codec_info = aac_codec.audio()?;

            let mut enc = codec::context::Context::new_with_codec(aac_codec)
                .encoder()
                .audio()?;

            let channel_layout = aac_codec_info
                .channel_layouts()
                .map(|cls| cls.best(audio_dec.channel_layout().channels()))
                .unwrap_or(ChannelLayout::STEREO);

            if global_header {
                enc.set_flags(codec::Flags::GLOBAL_HEADER);
            }
            enc.set_rate(audio_dec.rate() as i32);
            enc.set_channel_layout(channel_layout);
            enc.set_format(
                aac_codec_info
                    .formats()
                    .ok_or_else(|| {
                        JobError::OtherFatal("AAC encoder has no supported formats".into())
                    })?
                    .next()
                    .ok_or_else(|| {
                        JobError::OtherFatal("AAC encoder has no supported formats".into())
                    })?,
            );
            enc.set_bit_rate((64000 + (quality as u32) * 1280) as usize);
            enc.set_time_base((1, audio_dec.rate() as i32));

            let enc = enc.open_as(aac_codec_info)?;

            {
                let mut ost = octx.add_stream(aac_codec)?;
                ost.set_parameters(&enc);
                ost.set_time_base((1, audio_dec.rate() as i32));
            }

            let ost_idx = octx.streams().count() - 1;

            let filter = setup_audio_filter(audio_dec, &enc)?;

            audio_encoder = Some(enc);
            audio_filter = Some(filter);
            audio_ost_index = Some(ost_idx);
        }
    }

    octx.set_metadata(ictx.metadata().to_owned());
    octx.write_header()?;

    if let Some(ost_idx) = audio_ost_index {
        audio_ostb = Some(
            octx.stream(ost_idx)
                .ok_or_else(|| JobError::OtherFatal("Missing audio output stream".into()))?
                .time_base(),
        );
    }

    let video_ostb = octx
        .stream(0)
        .ok_or_else(|| JobError::OtherFatal("No output stream 0".to_string()))?
        .time_base();

    let out_path = output_path_str.clone();
    let decode_task = tokio::task::spawn_blocking(move || -> Result<u64, JobError> {
        decode_av_frames(
            &mut ictx,
            &mut video_decoder,
            audio_decoder.as_mut(),
            video_stream_index,
            audio_stream_index,
            &out_path,
            tx,
            cancelled_decode,
            audio_passthrough,
        )
    });

    let encode_task = tokio::task::spawn_blocking(move || -> Result<(), JobError> {
        encode_av_packets(
            &mut octx,
            &mut video_encoder,
            audio_encoder.as_mut(),
            audio_filter.as_mut(),
            &mut rx,
            video_istb,
            video_ostb,
            audio_istb.unwrap_or(Rational(0, 1)),
            audio_ostb.unwrap_or(Rational(0, 1)),
            audio_ost_index,
        )?;
        octx.write_trailer().map_err(JobError::from)
    });

    let (packet_count, _) = tokio::try_join!(decode_task, encode_task)?;

    tracing::info!(
        "Video compression finished: {} total packets",
        packet_count?
    );

    let compressed_size = std::fs::metadata(&output_path_str)?.len();

    if original_size > 0 && compressed_size >= original_size {
        let _ = std::fs::remove_file(&output_path_str);
        let meta = std::fs::metadata(&temp_path)?.len();
        return Ok((temp_path, meta, original_mime));
    }

    let _ = std::fs::remove_file(&temp_path);
    Ok((output_path_str, compressed_size, "video/mp4".to_string()))
}

#[allow(clippy::too_many_arguments)]
fn decode_av_frames(
    ictx: &mut Input,
    video_decoder: &mut Video,
    mut audio_decoder: Option<&mut decoder::Audio>,
    video_stream_index: usize,
    audio_stream_index: Option<usize>,
    out_path: &str,
    tx: Sender<MuxItem>,
    cancelled: Arc<AtomicBool>,
    audio_passthrough: bool,
) -> Result<u64, JobError> {
    let mut packet_count = 0u64;
    let log_interval = 500u64;

    for (stream, packet) in ictx.packets() {
        if cancelled.load(Ordering::Relaxed) {
            tracing::warn!("Video compression cancelled due to timeout");
            let _ = std::fs::remove_file(out_path);
            return Err(JobError::OtherFatal(
                "Video compression cancelled due to timeout".into(),
            ));
        }

        let stream_idx = stream.index();

        if stream_idx == video_stream_index {
            packet_count += 1;
            if packet_count.is_multiple_of(log_interval) {
                tracing::info!(
                    "Video compression progress: {} packets processed",
                    packet_count
                );
            }

            video_decoder.send_packet(&packet)?;
            let mut frame = frame::Video::empty();
            while video_decoder.receive_frame(&mut frame).is_ok() {
                let pts = frame.timestamp();
                frame.set_pts(pts);
                frame.set_kind(picture::Type::None);
                tx.blocking_send(MuxItem::Video(frame))?;
                frame = frame::Video::empty();
            }
        } else if let Some(audio_idx) = audio_stream_index
            && stream_idx == audio_idx
        {
            if audio_passthrough {
                tx.blocking_send(MuxItem::AudioPacket(packet))?;
            } else if let Some(ref mut audio_dec) = audio_decoder {
                audio_dec.send_packet(&packet)?;
                let mut frame = frame::Audio::empty();
                while audio_dec.receive_frame(&mut frame).is_ok() {
                    let pts = frame.timestamp();
                    frame.set_pts(pts);
                    tx.blocking_send(MuxItem::Audio(frame))?;
                    frame = frame::Audio::empty();
                }
            }
        }
    }

    // Flush video decoder
    video_decoder.send_eof()?;
    let mut frame = frame::Video::empty();
    while video_decoder.receive_frame(&mut frame).is_ok() {
        let pts = frame.timestamp();
        frame.set_pts(pts);
        frame.set_kind(picture::Type::None);
        tx.blocking_send(MuxItem::Video(frame))?;
        frame = frame::Video::empty();
    }

    // Flush audio decoder — only needed when re-encoding.
    if !audio_passthrough && let Some(ref mut audio_dec) = audio_decoder {
        audio_dec.send_eof()?;
        let mut frame = frame::Audio::empty();
        while audio_dec.receive_frame(&mut frame).is_ok() {
            let pts = frame.timestamp();
            frame.set_pts(pts);
            tx.blocking_send(MuxItem::Audio(frame))?;
            frame = frame::Audio::empty();
        }
    }

    Ok(packet_count)
}

#[allow(clippy::too_many_arguments)]
fn encode_av_packets(
    octx: &mut Output,
    video_encoder: &mut encoder::Video,
    mut audio_encoder: Option<&mut codec::encoder::audio::Encoder>,
    mut audio_filter: Option<&mut filter::Graph>,
    rx: &mut Receiver<MuxItem>,
    video_istb: Rational,
    video_ostb: Rational,
    audio_istb: Rational,
    audio_ostb: Rational,
    audio_ost_index: Option<usize>,
) -> Result<(), JobError> {
    while let Some(item) = rx.blocking_recv() {
        match item {
            MuxItem::Video(frame) => {
                video_encoder.send_frame(&frame)?;

                let mut encoded = Packet::empty();
                while video_encoder.receive_packet(&mut encoded).is_ok() {
                    encoded.set_stream(0);
                    encoded.rescale_ts(video_istb, video_ostb);
                    encoded.write_interleaved(octx)?;
                }
            }
            MuxItem::Audio(frame) => {
                if let Some(ref mut afilt) = audio_filter
                    && let Some(ref mut aenc) = audio_encoder
                {
                    let ast_idx = audio_ost_index.unwrap_or(1);

                    afilt
                        .get("in")
                        .ok_or_else(|| JobError::OtherFatal("Missing 'in' filter context".into()))?
                        .source()
                        .add(&frame)?;

                    let mut filtered = frame::Audio::empty();
                    while afilt
                        .get("out")
                        .ok_or_else(|| JobError::OtherFatal("Missing 'out' filter context".into()))?
                        .sink()
                        .frame(&mut filtered)
                        .is_ok()
                    {
                        aenc.send_frame(&filtered)?;

                        let mut encoded = Packet::empty();
                        while aenc.receive_packet(&mut encoded).is_ok() {
                            encoded.set_stream(ast_idx);
                            encoded.rescale_ts(audio_istb, audio_ostb);
                            encoded.write_interleaved(octx)?;
                        }
                        filtered = frame::Audio::empty();
                    }
                }
            }
            MuxItem::AudioPacket(mut packet) => {
                if let Some(ast_idx) = audio_ost_index {
                    packet.set_stream(ast_idx);
                    packet.rescale_ts(audio_istb, audio_ostb);
                    packet.write_interleaved(octx)?;
                }
            }
        }
    }

    // Flush audio filter
    if let Some(ref mut afilt) = audio_filter {
        if let Some(ref mut aenc) = audio_encoder {
            let ast_idx = audio_ost_index.unwrap_or(1);

            afilt
                .get("in")
                .ok_or_else(|| {
                    JobError::OtherFatal("Missing 'in' filter context during flush".into())
                })?
                .source()
                .flush()?;

            let mut filtered = frame::Audio::empty();
            while afilt
                .get("out")
                .ok_or_else(|| {
                    JobError::OtherFatal("Missing 'out' filter context during flush".into())
                })?
                .sink()
                .frame(&mut filtered)
                .is_ok()
            {
                aenc.send_frame(&filtered)?;

                let mut encoded = Packet::empty();
                while aenc.receive_packet(&mut encoded).is_ok() {
                    encoded.set_stream(ast_idx);
                    encoded.rescale_ts(audio_istb, audio_ostb);
                    encoded.write_interleaved(octx)?;
                }
                filtered = frame::Audio::empty();
            }
        }
    }

    // Flush video encoder
    video_encoder.send_eof()?;
    {
        let mut encoded = Packet::empty();
        while video_encoder.receive_packet(&mut encoded).is_ok() {
            encoded.set_stream(0);
            encoded.rescale_ts(video_istb, video_ostb);
            encoded.write_interleaved(octx)?;
        }
    }

    // Flush audio encoder
    if let Some(ref mut aenc) = audio_encoder {
        aenc.send_eof()?;
        let ast_idx = audio_ost_index.unwrap_or(1);
        let mut encoded = Packet::empty();
        while aenc.receive_packet(&mut encoded).is_ok() {
            encoded.set_stream(ast_idx);
            encoded.rescale_ts(audio_istb, audio_ostb);
            encoded.write_interleaved(octx)?;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_mp4_compatible_audio() {
        use ffmpeg_next::codec::Id;
        assert!(mp4_compatible_audio(Id::AAC));
        assert!(mp4_compatible_audio(Id::MP3));
        assert!(mp4_compatible_audio(Id::AC3));
        assert!(mp4_compatible_audio(Id::EAC3));
        assert!(mp4_compatible_audio(Id::FLAC));
        assert!(mp4_compatible_audio(Id::OPUS));
        assert!(mp4_compatible_audio(Id::VORBIS));
        assert!(mp4_compatible_audio(Id::PCM_S16LE));
        assert!(mp4_compatible_audio(Id::PCM_S24BE));
        assert!(mp4_compatible_audio(Id::PCM_S32LE));
        assert!(!mp4_compatible_audio(Id::None));
        assert!(!mp4_compatible_audio(Id::TRUEHD));
        assert!(!mp4_compatible_audio(Id::ALAC));
        assert!(!mp4_compatible_audio(Id::WMAV1));
        assert!(!mp4_compatible_audio(Id::WMAV2));
    }
}
