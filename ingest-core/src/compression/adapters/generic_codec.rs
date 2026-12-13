use std::{
    io,
    path::Path,
    pin::Pin,
    sync::Arc,
    sync::atomic::{AtomicBool, Ordering},
    task::{Context, Poll},
};

use tokio::io::{AsyncRead, ReadBuf};

use crate::{
    compression::domain::{GenericCompressionStrategy, generic_compression_extension},
    shared::domain::error::JobError,
};

pub async fn compress_generic_local(
    temp_path: &str,
    original_name: &str,
    strategy: &GenericCompressionStrategy,
    quality: u8,
    cancelled: Arc<AtomicBool>,
) -> Result<(String, u64, GenericCompressionStrategy), JobError> {
    match strategy {
        GenericCompressionStrategy::OriginalFormat | GenericCompressionStrategy::None => {
            let meta = std::fs::metadata(temp_path)?;
            return Ok((temp_path.to_string(), meta.len(), strategy.clone()));
        }
        GenericCompressionStrategy::Gzip
        | GenericCompressionStrategy::Zstd
        | GenericCompressionStrategy::Zip
        | GenericCompressionStrategy::SevenZ => {}
    }

    let parent = Path::new(temp_path).parent().unwrap_or(Path::new("."));
    let ext = generic_compression_extension(strategy);
    let output_path = parent.join(original_name).with_extension(ext);
    let output_path_str = output_path.to_string_lossy().to_string();

    let input_path = temp_path.to_string();
    let out_path = output_path_str.clone();
    let applied = strategy.clone();
    let applied_for_return = applied.clone();
    let cancelled = cancelled.clone();

    let result = tokio::task::spawn_blocking(move || -> Result<(String, u64), JobError> {
        let level_0_9 = ((quality.max(1) as u32 * 9) / 100).clamp(1, 9);

        let check_cancel = || -> Result<(), JobError> {
            if cancelled.load(Ordering::Relaxed) {
                Err(JobError::OtherFatal("Generic compression cancelled".into()))
            } else {
                Ok(())
            }
        };

        match &applied {
            GenericCompressionStrategy::Gzip => {
                check_cancel()?;
                let mut input = std::fs::File::open(&input_path)?;
                let output = std::fs::File::create(&out_path)?;
                let mut encoder =
                    flate2::write::GzEncoder::new(output, flate2::Compression::new(level_0_9));
                io::copy(&mut input, &mut encoder)?;
                encoder.finish()?;
            }
            GenericCompressionStrategy::Zstd => {
                check_cancel()?;
                let mut input = std::fs::File::open(&input_path)?;
                let output = std::fs::File::create(&out_path)?;
                let level = (quality as i32).clamp(1, 22);
                let mut encoder = zstd::stream::Encoder::new(output, level)?;
                io::copy(&mut input, &mut encoder)?;
                encoder.finish()?;
            }
            GenericCompressionStrategy::Zip => {
                check_cancel()?;
                let output = std::fs::File::create(&out_path)?;
                let mut zip = zip::ZipWriter::new(output);
                let fname = Path::new(&input_path)
                    .file_name()
                    .map(|s| s.to_string_lossy().to_string())
                    .unwrap_or_else(|| "file".to_string());
                let opts = zip::write::SimpleFileOptions::default()
                    .compression_method(zip::CompressionMethod::Deflated)
                    .compression_level(Some(level_0_9 as i64));
                zip.start_file(fname, opts)?;
                let mut input = std::fs::File::open(&input_path)?;
                io::copy(&mut input, &mut zip)?;
                zip.finish()?;
            }
            GenericCompressionStrategy::SevenZ => {
                check_cancel()?;
                let mut writer = sevenz_rust::SevenZWriter::create(&out_path)?;
                let lzma2_opts = sevenz_rust::lzma::LZMA2Options::with_preset(level_0_9);
                writer.set_content_methods(vec![sevenz_rust::SevenZMethodConfiguration::from(
                    lzma2_opts,
                )]);
                writer.push_source_path(Path::new(&input_path), |_| {
                    !cancelled.load(Ordering::Relaxed)
                })?;
                writer.finish()?;
            }
            GenericCompressionStrategy::OriginalFormat | GenericCompressionStrategy::None => {}
        }

        let compressed_size = std::fs::metadata(&out_path)?.len();
        Ok((out_path, compressed_size))
    })
    .await??;

    // Keep compressed only if it's actually smaller
    let original_size = std::fs::metadata(temp_path)?.len();
    if original_size > 0 && result.1 >= original_size {
        std::fs::remove_file(&result.0).ok();
        return Ok((
            temp_path.to_string(),
            original_size,
            GenericCompressionStrategy::OriginalFormat,
        ));
    }

    Ok((result.0, result.1, applied_for_return))
}

/// `AsyncRead` adapter that pumps a synchronous `Read` (driven on a
/// blocking task) into an async consumer via a bounded mpsc channel.
pub(crate) struct BlockingReader {
    rx: tokio::sync::mpsc::Receiver<std::io::Result<Vec<u8>>>,
    current: Vec<u8>,
    current_pos: usize,
    finished: bool,
}

impl BlockingReader {
    fn new(rx: tokio::sync::mpsc::Receiver<std::io::Result<Vec<u8>>>) -> Self {
        Self {
            rx,
            current: Vec::new(),
            current_pos: 0,
            finished: false,
        }
    }
}

impl AsyncRead for BlockingReader {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        loop {
            if self.current_pos < self.current.len() {
                let remaining = self.current.len() - self.current_pos;
                let to_copy = remaining.min(buf.remaining());
                buf.put_slice(&self.current[self.current_pos..self.current_pos + to_copy]);
                self.current_pos += to_copy;
                return Poll::Ready(Ok(()));
            }
            if self.finished {
                return Poll::Ready(Ok(()));
            }
            match Pin::new(&mut self.rx).poll_recv(cx) {
                Poll::Ready(Some(Ok(bytes))) => {
                    self.current = bytes;
                    self.current_pos = 0;
                }
                Poll::Ready(Some(Err(e))) => {
                    self.finished = true;
                    return Poll::Ready(Err(e));
                }
                Poll::Ready(None) => {
                    self.finished = true;
                    return Poll::Ready(Ok(()));
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

/// Stream-decompress the bytes produced by `input` using the named strategy.
/// `max_bytes` truncates the output at the given length (0 means no limit).
pub fn decompress_generic_reader(
    mut input: Box<dyn AsyncRead + Unpin + Send>,
    compression: &str,
    max_bytes: u64,
) -> Pin<Box<dyn AsyncRead + Send>> {
    let compression = compression.to_string();
    let (tx, rx) = tokio::sync::mpsc::channel::<std::io::Result<Vec<u8>>>(8);

    let needs_seek = matches!(compression.as_str(), "zip" | "7z");
    let tx_clone = tx.clone();
    let compression_clone = compression.clone();

    if needs_seek {
        tokio::spawn(async move {
            use tokio::io::AsyncReadExt;
            let mut buffered = Vec::new();
            let result = match input.read_to_end(&mut buffered).await {
                Ok(_) => {
                    let tx_inner = tx_clone.clone();
                    let compression_inner = compression_clone.clone();
                    tokio::task::spawn_blocking(move || {
                        let result =
                            decompress_buffered(&compression_inner, buffered, max_bytes, &tx_inner);
                        if let Err(e) = result {
                            let _ = tx_inner.blocking_send(Err(e));
                        }
                    });
                    Ok(())
                }
                Err(e) => Err(e),
            };
            if let Err(e) = result {
                let _ = tx_clone.send(Err(e)).await;
            }
        });
    } else {
        tokio::task::spawn_blocking(move || {
            use tokio_util::io::SyncIoBridge;
            let sync_input = SyncIoBridge::new(input);
            let result = decompress_streaming(sync_input, &compression_clone, max_bytes, &tx);
            if let Err(e) = result {
                let _ = tx.blocking_send(Err(e));
            }
        });
    }

    let reader = BlockingReader::new(rx);
    Box::pin(reader)
}

fn decompress_streaming<R: std::io::Read + Send + 'static>(
    sync_input: R,
    compression: &str,
    max_bytes: u64,
    tx: &tokio::sync::mpsc::Sender<std::io::Result<Vec<u8>>>,
) -> std::io::Result<()> {
    use std::io::Read;
    let mut reader: Box<dyn Read + Send> = match compression {
        "gzip" => Box::new(flate2::read::GzDecoder::new(sync_input)),
        "zstd" => Box::new(zstd::stream::Decoder::new(sync_input)?),
        "" | "none" | "originalformat" => Box::new(sync_input),
        other => {
            tracing::warn!(
                compression = %other,
                "Unknown chunk compression strategy; passing bytes through"
            );
            Box::new(sync_input)
        }
    };

    let mut buf = vec![0u8; 64 * 1024];
    let mut sent: u64 = 0;
    loop {
        if max_bytes > 0 && sent >= max_bytes {
            return Ok(());
        }
        let n = reader.read(&mut buf)?;
        if n == 0 {
            return Ok(());
        }
        let to_send = if max_bytes > 0 {
            let allowed = (max_bytes - sent) as usize;
            n.min(allowed)
        } else {
            n
        };
        if to_send == 0 {
            return Ok(());
        }
        if tx.blocking_send(Ok(buf[..to_send].to_vec())).is_err() {
            return Ok(());
        }
        sent += to_send as u64;
    }
}

fn decompress_buffered(
    compression: &str,
    buffered: Vec<u8>,
    max_bytes: u64,
    tx: &tokio::sync::mpsc::Sender<std::io::Result<Vec<u8>>>,
) -> std::io::Result<()> {
    use std::io::Read;
    let len = buffered.len() as u64;
    let cursor = std::io::Cursor::new(buffered);

    match compression {
        "zip" => {
            let mut archive = zip::ZipArchive::new(cursor)?;
            if archive.len() == 0 {
                return Ok(());
            }
            let file: zip::read::ZipFile<'_, std::io::Cursor<Vec<u8>>> = archive.by_index(0)?;
            let limit = if max_bytes > 0 { max_bytes } else { u64::MAX };
            let mut limited = file.take(limit);
            let mut buf = vec![0u8; 64 * 1024];
            loop {
                let n = limited.read(&mut buf)?;
                if n == 0 {
                    return Ok(());
                }
                if tx.blocking_send(Ok(buf[..n].to_vec())).is_err() {
                    return Ok(());
                }
            }
        }
        "7z" => {
            let mut reader =
                sevenz_rust::SevenZReader::new(cursor, len, sevenz_rust::Password::empty())
                    .map_err(|e| {
                        std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string())
                    })?;
            let mut sent: u64 = 0;
            let mut buf = vec![0u8; 64 * 1024];
            reader
                .for_each_entries(|_entry, entry_reader| {
                    loop {
                        if max_bytes > 0 && sent >= max_bytes {
                            return Ok(false);
                        }
                        let n = entry_reader.read(&mut buf)?;
                        if n == 0 {
                            return Ok(true);
                        }
                        let to_send = if max_bytes > 0 {
                            let allowed = (max_bytes - sent) as usize;
                            n.min(allowed)
                        } else {
                            n
                        };
                        if to_send == 0 {
                            return Ok(false);
                        }
                        if tx.blocking_send(Ok(buf[..to_send].to_vec())).is_err() {
                            return Ok(false);
                        }
                        sent += to_send as u64;
                    }
                })
                .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e.to_string()))?;
            Ok(())
        }
        _ => unreachable!("decompress_buffered called for non-seek strategy: {compression}"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compression::domain::GenericCompressionStrategy;
    use sha2::Digest;

    fn create_compressible_data(dir: &std::path::Path) -> std::path::PathBuf {
        let input = dir.join("test.txt");
        let content =
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA\n".repeat(2000);
        std::fs::write(&input, content).unwrap();
        input
    }

    #[tokio::test]
    async fn test_compress_generic_gzip() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&dir).unwrap();
        let input = create_compressible_data(&dir);

        let (path, size, applied) = compress_generic_local(
            input.to_str().unwrap(),
            "test",
            &GenericCompressionStrategy::Gzip,
            5,
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await
        .unwrap();

        assert!(size > 0);
        assert_eq!(
            std::path::Path::new(&path)
                .extension()
                .map(|e| e.to_string_lossy()),
            Some("gz".into())
        );
        assert_eq!(applied, GenericCompressionStrategy::Gzip);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn test_compress_generic_zstd() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&dir).unwrap();
        let input = create_compressible_data(&dir);

        let (path, size, applied) = compress_generic_local(
            input.to_str().unwrap(),
            "test",
            &GenericCompressionStrategy::Zstd,
            5,
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await
        .unwrap();

        assert!(size > 0);
        assert_eq!(
            std::path::Path::new(&path)
                .extension()
                .map(|e| e.to_string_lossy()),
            Some("zst".into())
        );
        assert_eq!(applied, GenericCompressionStrategy::Zstd);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn test_compress_generic_zip() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&dir).unwrap();
        let input = create_compressible_data(&dir);

        let (path, size, applied) = compress_generic_local(
            input.to_str().unwrap(),
            "test",
            &GenericCompressionStrategy::Zip,
            5,
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await
        .unwrap();

        assert!(size > 0);
        assert_eq!(
            std::path::Path::new(&path)
                .extension()
                .map(|e| e.to_string_lossy()),
            Some("zip".into())
        );
        assert_eq!(applied, GenericCompressionStrategy::Zip);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn test_compress_generic_sevenz() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&dir).unwrap();
        let input = create_compressible_data(&dir);

        let (path, size, applied) = compress_generic_local(
            input.to_str().unwrap(),
            "test",
            &GenericCompressionStrategy::SevenZ,
            5,
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await
        .unwrap();

        assert!(size > 0);
        assert_eq!(
            std::path::Path::new(&path)
                .extension()
                .map(|e| e.to_string_lossy()),
            Some("7z".into())
        );
        assert_eq!(applied, GenericCompressionStrategy::SevenZ);
        std::fs::remove_dir_all(&dir).ok();
    }

    fn create_stress_data(dir: &std::path::Path) -> std::path::PathBuf {
        let line = "The quick brown fox jumps over the lazy dog. \
                    Pack my box with five dozen liquor jugs. 0123456789.\n";
        let body = line.repeat(8 * 1024);
        let input = dir.join("stress.txt");
        std::fs::write(&input, body).unwrap();
        input
    }

    async fn compress_at_quality(
        dir: &std::path::Path,
        strategy: GenericCompressionStrategy,
        quality: u8,
    ) -> u64 {
        let src = dir.join(format!("q{}_{}.txt", quality, uuid::Uuid::new_v4()));
        std::fs::copy(dir.join("stress.txt"), &src).unwrap();
        let (out, size, _applied) = compress_generic_local(
            src.to_str().unwrap(),
            "stress",
            &strategy,
            quality,
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await
        .unwrap();
        assert!(size > 0, "{strategy:?}@q{quality} produced empty output");
        let _ = out;
        size
    }

    #[tokio::test]
    async fn test_compress_generic_gzip_levels_differ() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&dir).unwrap();
        create_stress_data(&dir);

        let low = compress_at_quality(&dir, GenericCompressionStrategy::Gzip, 10).await;
        let high = compress_at_quality(&dir, GenericCompressionStrategy::Gzip, 95).await;
        assert!(high <= low, "gzip q95 ({high}) > q10 ({low})");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn test_compress_generic_zip_levels_differ() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&dir).unwrap();
        create_stress_data(&dir);

        let low = compress_at_quality(&dir, GenericCompressionStrategy::Zip, 10).await;
        let high = compress_at_quality(&dir, GenericCompressionStrategy::Zip, 95).await;
        assert!(high <= low, "zip q95 ({high}) > q10 ({low})");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    #[ignore = "LZMA2 preset sweep on 512 KiB takes ~5-10s; run with --ignored"]
    async fn test_compress_generic_sevenz_levels_differ() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&dir).unwrap();
        create_stress_data(&dir);

        let low = compress_at_quality(&dir, GenericCompressionStrategy::SevenZ, 10).await;
        let high = compress_at_quality(&dir, GenericCompressionStrategy::SevenZ, 95).await;
        assert!(high <= low, "7z q95 ({high}) > q10 ({low})");
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn test_compress_generic_original_format() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&dir).unwrap();
        let input = dir.join("test.txt");
        std::fs::write(&input, "Hello, world!").unwrap();
        let input_str = input.to_str().unwrap().to_string();

        let (path, size, applied) = compress_generic_local(
            input_str.as_str(),
            "test",
            &GenericCompressionStrategy::OriginalFormat,
            5,
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await
        .unwrap();

        assert!(size > 0);
        assert_eq!(path, input_str);
        assert_eq!(applied, GenericCompressionStrategy::OriginalFormat);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn test_compress_generic_none() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&dir).unwrap();
        let input = dir.join("test.txt");
        std::fs::write(&input, "Hello, world!").unwrap();
        let input_str = input.to_str().unwrap().to_string();

        let (path, size, applied) = compress_generic_local(
            input_str.as_str(),
            "test",
            &GenericCompressionStrategy::None,
            5,
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await
        .unwrap();

        assert!(size > 0);
        assert_eq!(path, input_str);
        assert_eq!(applied, GenericCompressionStrategy::None);
        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn test_compress_generic_incompressible_falls_back_to_original() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&dir).unwrap();
        let input = dir.join("random.bin");
        let mut data = Vec::with_capacity(1024 * 1024);
        for i in 0u32..32768 {
            let mut hasher = sha2::Sha256::new();
            hasher.update(i.to_le_bytes());
            data.extend_from_slice(&hasher.finalize());
        }
        std::fs::write(&input, &data).unwrap();
        let input_str = input.to_str().unwrap().to_string();

        let (path, size, applied) = compress_generic_local(
            input_str.as_str(),
            "random",
            &GenericCompressionStrategy::Gzip,
            5,
            std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await
        .unwrap();

        assert_eq!(size, data.len() as u64);
        assert_eq!(path, input_str);
        assert_eq!(applied, GenericCompressionStrategy::OriginalFormat);
        assert!(!std::path::Path::new(&format!("{input_str}.gz")).exists());
        std::fs::remove_dir_all(&dir).ok();
    }

    use tokio::io::AsyncReadExt;

    async fn read_all(mut r: Pin<Box<dyn AsyncRead + Send>>) -> std::io::Result<Vec<u8>> {
        let mut out = Vec::new();
        r.read_to_end(&mut out).await?;
        Ok(out)
    }

    fn gzip_encode(data: &[u8]) -> Vec<u8> {
        use flate2::Compression;
        use flate2::write::GzEncoder;
        use std::io::Write;
        let mut enc = GzEncoder::new(Vec::new(), Compression::new(6));
        enc.write_all(data).unwrap();
        enc.finish().unwrap()
    }

    fn zstd_encode(data: &[u8]) -> Vec<u8> {
        zstd::stream::encode_all(data, 3).unwrap()
    }

    fn zip_encode(data: &[u8]) -> Vec<u8> {
        use std::io::Write;
        let mut buf = Vec::new();
        {
            let mut zw = zip::ZipWriter::new(std::io::Cursor::new(&mut buf));
            let opts = zip::write::SimpleFileOptions::default()
                .compression_method(zip::CompressionMethod::Deflated)
                .compression_level(Some(6));
            zw.start_file("payload.bin", opts).unwrap();
            zw.write_all(data).unwrap();
            zw.finish().unwrap();
        }
        buf
    }

    fn sevenz_encode(data: &[u8]) -> Vec<u8> {
        let tmp_in = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        std::fs::write(&tmp_in, data).unwrap();
        let tmp_out = std::env::temp_dir().join(format!("{}.7z", uuid::Uuid::new_v4()));
        {
            let mut szw = sevenz_rust::SevenZWriter::create(&tmp_out).unwrap();
            let lzma2_opts = sevenz_rust::lzma::LZMA2Options::with_preset(6);
            szw.set_content_methods(vec![sevenz_rust::SevenZMethodConfiguration::from(
                lzma2_opts,
            )]);
            szw.push_source_path(&tmp_in, |_| true).unwrap();
            szw.finish().unwrap();
        }
        let buf = std::fs::read(&tmp_out).unwrap();
        std::fs::remove_file(&tmp_in).ok();
        std::fs::remove_file(&tmp_out).ok();
        buf
    }

    fn temp_dir() -> std::path::PathBuf {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&dir).unwrap();
        dir
    }

    #[tokio::test]
    async fn test_decompress_generic_gzip_roundtrip() {
        let original: Vec<u8> = (0..64 * 1024).map(|i| (i % 251) as u8).collect();
        let encoded = gzip_encode(&original);
        let input: Box<dyn AsyncRead + Unpin + Send> = Box::new(std::io::Cursor::new(encoded));
        let reader = decompress_generic_reader(input, "gzip", original.len() as u64);
        let out = read_all(reader).await.unwrap();
        assert_eq!(out, original);
    }

    #[tokio::test]
    async fn test_decompress_generic_zstd_roundtrip() {
        let original: Vec<u8> = (0..128 * 1024u32)
            .map(|i| (i.wrapping_mul(31) % 251) as u8)
            .collect();
        let encoded = zstd_encode(&original);
        let input: Box<dyn AsyncRead + Unpin + Send> = Box::new(std::io::Cursor::new(encoded));
        let reader = decompress_generic_reader(input, "zstd", original.len() as u64);
        let out = read_all(reader).await.unwrap();
        assert_eq!(out, original);
    }

    #[tokio::test]
    async fn test_decompress_generic_zip_roundtrip() {
        let original: Vec<u8> = (0..32 * 1024u32)
            .map(|i| (i.wrapping_mul(13) % 251) as u8)
            .collect();
        let encoded = zip_encode(&original);
        let input: Box<dyn AsyncRead + Unpin + Send> = Box::new(std::io::Cursor::new(encoded));
        let reader = decompress_generic_reader(input, "zip", original.len() as u64);
        let out = read_all(reader).await.unwrap();
        assert_eq!(out, original);
    }

    #[tokio::test]
    async fn test_decompress_generic_7z_roundtrip() {
        let original: Vec<u8> = (0..16 * 1024u32)
            .map(|i| (i.wrapping_mul(7) % 251) as u8)
            .collect();
        let encoded = sevenz_encode(&original);
        let input: Box<dyn AsyncRead + Unpin + Send> = Box::new(std::io::Cursor::new(encoded));
        let reader = decompress_generic_reader(input, "7z", original.len() as u64);
        let out = read_all(reader).await.unwrap();
        assert_eq!(out, original);
    }

    #[tokio::test]
    async fn test_decompress_generic_passthrough() {
        let original: Vec<u8> = b"hello world, no compression here".to_vec();
        let input: Box<dyn AsyncRead + Unpin + Send> =
            Box::new(std::io::Cursor::new(original.clone()));
        let reader = decompress_generic_reader(input, "", 0);
        let out = read_all(reader).await.unwrap();
        assert_eq!(out, original);
    }

    #[tokio::test]
    async fn test_decompress_generic_unknown_strategy_passthrough() {
        let original: Vec<u8> = b"mystery bytes".to_vec();
        let input: Box<dyn AsyncRead + Unpin + Send> =
            Box::new(std::io::Cursor::new(original.clone()));
        let reader = decompress_generic_reader(input, "not-a-real-codec", 0);
        let out = read_all(reader).await.unwrap();
        assert_eq!(out, original);
    }

    #[tokio::test]
    async fn test_decompress_generic_max_bytes_truncates() {
        let original: Vec<u8> = (0..8192).map(|i| (i % 251) as u8).collect();
        let encoded = gzip_encode(&original);
        let input: Box<dyn AsyncRead + Unpin + Send> = Box::new(std::io::Cursor::new(encoded));
        let reader = decompress_generic_reader(input, "gzip", 100);
        let out = read_all(reader).await.unwrap();
        assert_eq!(out.len(), 100);
        assert_eq!(out, &original[..100]);
    }

    #[tokio::test]
    async fn test_decompress_generic_from_file() {
        let original: Vec<u8> = (0..4096).map(|i| (i % 251) as u8).collect();
        let encoded = gzip_encode(&original);
        let dir = temp_dir();
        let path = dir.join("payload.bin.gz");
        std::fs::write(&path, &encoded).unwrap();

        let file = tokio::fs::File::open(&path).await.unwrap();
        let input: Box<dyn AsyncRead + Unpin + Send> = Box::new(file);
        let reader = decompress_generic_reader(input, "gzip", original.len() as u64);
        let out = read_all(reader).await.unwrap();
        assert_eq!(out, original);

        std::fs::remove_dir_all(&dir).ok();
    }
}
