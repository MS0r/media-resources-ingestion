pub mod generic_codec;
pub mod image_codec;
pub mod video_codec;

pub use generic_codec::{compress_generic_local, decompress_generic_reader};
pub use image_codec::compress_image_local;
pub use video_codec::{compress_video_local, mp4_compatible_audio};
