use std::path::Path;

use crate::{compression::domain::ImageCompressionStrategy, shared::domain::error::JobError};

pub async fn compress_image_local(
    original_name: &str,
    mime_type: &str,
    original_size: u64,
    quality: u8,
    temp_path: &str,
    strategy: &ImageCompressionStrategy,
) -> Result<(String, u64, String), JobError> {
    let original_name = original_name.to_string();
    let mime_type = mime_type.to_string();
    let temp_path = temp_path.to_string();
    let strategy = strategy.clone();

    tokio::task::spawn_blocking(move || {
        compress_image_local_inner(
            &original_name,
            &mime_type,
            original_size,
            quality,
            &temp_path,
            &strategy,
        )
    })
    .await
    .map_err(|e| JobError::OtherFatal(format!("Image compression join failed: {e}")))?
}

fn compress_image_local_inner(
    original_name: &str,
    mime_type: &str,
    original_size: u64,
    quality: u8,
    temp_path: &str,
    strategy: &ImageCompressionStrategy,
) -> Result<(String, u64, String), JobError> {
    use image::{
        ExtendedColorType, ImageEncoder, ImageFormat, ImageReader,
        codecs::{avif::AvifEncoder, webp::WebPEncoder},
    };
    use std::fs::File;
    use std::io::BufWriter;

    if mime_type == "image/webp"
        && matches!(
            strategy,
            ImageCompressionStrategy::Webp | ImageCompressionStrategy::LosslessWebp
        )
    {
        let meta = std::fs::metadata(temp_path)?;
        return Ok((temp_path.to_string(), meta.len(), mime_type.to_string()));
    }

    let format = match mime_type {
        "image/jpeg" | "image/jpg" => ImageFormat::Jpeg,
        "image/png" => ImageFormat::Png,
        "image/gif" => ImageFormat::Gif,
        "image/webp" => ImageFormat::WebP,
        _ => {
            return Err(JobError::OtherFatal(
                "Unsupported image format for compression".into(),
            ));
        }
    };

    tracing::info!("Compressing image: {}", original_name);
    let mut reader = ImageReader::open(temp_path)?;
    reader.set_format(format);
    let img = reader.decode()?;
    let rgba = img.to_rgba8();
    let (width, height) = rgba.dimensions();

    let ext = match strategy {
        ImageCompressionStrategy::Avif => "avif",
        _ => "webp",
    };

    let parent = Path::new(temp_path).parent().unwrap_or(Path::new("."));
    let output_path = parent.join(original_name).with_extension(ext);
    let output_path_str = output_path.to_string_lossy().to_string();

    tracing::debug!(
        "Decoding image for compression with strategy: {:?}, on temp_path: {}",
        strategy,
        temp_path
    );
    // `image 0.25` only exposes a lossless WebP encoder
    // (`WebPEncoder::new_lossless`); there is no public lossy path.
    // Both `Webp` and `LosslessWebp` use it. The `Webp` variant is
    // retained for backward compatibility with existing YAML files.
    match strategy {
        ImageCompressionStrategy::Avif => {
            let file = File::create(&output_path)?;
            // speed 1-10 (1 slowest, 10 fastest); 4 is "balanced".
            // quality 1-100 (1 worst, 100 best); 0 is a sentinel that the
            // encoder rejects, so we floor at 1.
            AvifEncoder::new_with_speed_quality(BufWriter::new(file), 4, quality.max(1))
                .write_image(rgba.as_raw(), width, height, ExtendedColorType::Rgba8)?;
        }
        ImageCompressionStrategy::LosslessWebp | ImageCompressionStrategy::Webp => {
            let file = File::create(&output_path)?;
            WebPEncoder::new_lossless(BufWriter::new(file)).write_image(
                rgba.as_raw(),
                width,
                height,
                ExtendedColorType::Rgba8,
            )?;
        }
    }

    let compressed_size = std::fs::metadata(&output_path)?.len();

    if compressed_size >= original_size {
        std::fs::remove_file(&output_path)?;
        let meta = std::fs::metadata(temp_path)?;
        return Ok((temp_path.to_string(), meta.len(), mime_type.to_string()));
    }

    std::fs::remove_file(temp_path)?;
    let final_mime = match strategy {
        ImageCompressionStrategy::Avif => "image/avif",
        _ => "image/webp",
    };
    Ok((output_path_str, compressed_size, final_mime.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Build a noisy 256x256 RGBA8 image as a PNG on disk and return the path.
    fn write_test_png(dir: &std::path::Path) -> std::path::PathBuf {
        use image::{ImageBuffer, Rgba};
        let mut img: ImageBuffer<Rgba<u8>, Vec<u8>> = ImageBuffer::new(256, 256);
        for y in 0u32..256 {
            for x in 0u32..256 {
                let r = ((x.wrapping_mul(37) ^ y.wrapping_mul(53)) & 0xff) as u8;
                let g = ((x.wrapping_add(y).wrapping_mul(17)) & 0xff) as u8;
                let b = ((x.wrapping_sub(y).wrapping_mul(29)) & 0xff) as u8;
                img.put_pixel(x, y, Rgba([r, g, b, 255]));
            }
        }
        let path = dir.join("test.png");
        img.save(&path).unwrap();
        path
    }

    /// Build a 256x256 WebP file on disk and return the path.
    fn write_test_webp(dir: &std::path::Path) -> std::path::PathBuf {
        use image::{ExtendedColorType, ImageEncoder, codecs::webp::WebPEncoder};
        let mut rgba: Vec<u8> = Vec::with_capacity(256 * 256 * 4);
        for y in 0u32..256 {
            for x in 0u32..256 {
                rgba.push((x & 0xff) as u8);
                rgba.push((y & 0xff) as u8);
                rgba.push(((x.wrapping_add(y) / 2) & 0xff) as u8);
                rgba.push(255);
            }
        }
        let path = dir.join("test.webp");
        let f = std::fs::File::create(&path).unwrap();
        WebPEncoder::new_lossless(std::io::BufWriter::new(f))
            .write_image(&rgba, 256, 256, ExtendedColorType::Rgba8)
            .unwrap();
        path
    }

    #[tokio::test]
    async fn test_compress_image_avif_quality_round_trip() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&dir).unwrap();
        let original = write_test_png(&dir);
        let input_size = std::fs::metadata(&original).unwrap().len();

        let copy_a = dir.join("a.png");
        let copy_b = dir.join("b.png");
        std::fs::copy(&original, &copy_a).unwrap();
        std::fs::copy(&original, &copy_b).unwrap();

        let (_path30, size30, _mime30) = compress_image_local(
            "test",
            "image/png",
            input_size,
            30,
            copy_a.to_str().unwrap(),
            &ImageCompressionStrategy::Avif,
        )
        .await
        .unwrap();
        let (_path90, size90, _mime90) = compress_image_local(
            "test",
            "image/png",
            input_size,
            90,
            copy_b.to_str().unwrap(),
            &ImageCompressionStrategy::Avif,
        )
        .await
        .unwrap();

        assert!(size30 <= size90, "q30 ({}) > q90 ({})", size30, size90);

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn test_compress_image_webp_source_keeps_with_webp_strategy() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&dir).unwrap();
        let input = write_test_webp(&dir);
        let input_size = std::fs::metadata(&input).unwrap().len();

        let (path, size, mime) = compress_image_local(
            "test",
            "image/webp",
            input_size,
            80,
            input.to_str().unwrap(),
            &ImageCompressionStrategy::LosslessWebp,
        )
        .await
        .unwrap();
        assert_eq!(path, input.to_string_lossy());
        assert_eq!(size, input_size);
        assert_eq!(mime, "image/webp");

        std::fs::remove_dir_all(&dir).ok();
    }

    #[tokio::test]
    async fn test_compress_image_webp_source_with_avif_strategy() {
        let dir = std::env::temp_dir().join(uuid::Uuid::new_v4().to_string());
        std::fs::create_dir_all(&dir).unwrap();
        let input = write_test_webp(&dir);
        let input_size = std::fs::metadata(&input).unwrap().len();

        let (path, size, mime) = compress_image_local(
            "test",
            "image/webp",
            input_size,
            60,
            input.to_str().unwrap(),
            &ImageCompressionStrategy::Avif,
        )
        .await
        .unwrap();
        assert!(path.ends_with(".avif"), "expected .avif, got {path}");
        assert!(size > 0);
        assert_eq!(mime, "image/avif");

        std::fs::remove_dir_all(&dir).ok();
    }
}
