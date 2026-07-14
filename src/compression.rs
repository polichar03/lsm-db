use crate::error::DbError;
use std::io::{Write, Read};

#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub enum CompressionType {
    None,
    Snappy,
    LZ4,
    Zstd,
    Gzip,
}

impl CompressionType {
    pub fn compress(&self, data: &[u8]) -> Result<Vec<u8>, DbError> {
        match self {
            CompressionType::None => Ok(data.to_vec()),
            CompressionType::Snappy => {
                let mut encoder = snap::write::FrameEncoder::new(Vec::new());
                encoder.write_all(data)?;
                match encoder.into_inner() {
                    Ok(compressed) => Ok(compressed),
                    Err(_) => Err(DbError::CorruptedWal("snappy compression error")),
                }
            }
            CompressionType::LZ4 => {
                Ok(lz4_flex::compress(data))
            }
            CompressionType::Zstd => {
                let mut encoder = zstd::Encoder::new(Vec::new(), 3)
                    .map_err(|_| DbError::CorruptedWal("zstd encoder creation error"))?;
                encoder.write_all(data)?;
                encoder.finish()
                    .map_err(|_| DbError::CorruptedWal("zstd compression error"))
            }
            CompressionType::Gzip => {
                let mut encoder = flate2::write::GzEncoder::new(Vec::new(), flate2::Compression::default());
                encoder.write_all(data)?;
                encoder.finish()
                    .map_err(|_| DbError::CorruptedWal("gzip compression error"))
            }
        }
    }

    pub fn decompress(&self, data: &[u8]) -> Result<Vec<u8>, DbError> {
        match self {
            CompressionType::None => Ok(data.to_vec()),
            CompressionType::Snappy => {
                let mut decoder = snap::read::FrameDecoder::new(data);
                let mut decompressed = Vec::new();
                decoder.read_to_end(&mut decompressed)?;
                Ok(decompressed)
            }
            CompressionType::LZ4 => {
                lz4_flex::decompress(data, 0)
                    .map_err(|_| DbError::CorruptedWal("lz4 decompression error"))
            }
            CompressionType::Zstd => {
                let mut decoder = zstd::Decoder::new(data)
                    .map_err(|_| DbError::CorruptedWal("zstd decoder creation error"))?;
                let mut decompressed = Vec::new();
                decoder.read_to_end(&mut decompressed)?;
                Ok(decompressed)
            }
            CompressionType::Gzip => {
                let mut decoder = flate2::read::GzDecoder::new(data);
                let mut decompressed = Vec::new();
                decoder.read_to_end(&mut decompressed)?;
                Ok(decompressed)
            }
        }
    }

    pub fn as_byte(&self) -> u8 {
        match self {
            CompressionType::None => 0,
            CompressionType::Snappy => 1,
            CompressionType::LZ4 => 2,
            CompressionType::Zstd => 3,
            CompressionType::Gzip => 4,
        }
    }

    pub fn from_byte(byte: u8) -> Result<Self, DbError> {
        match byte {
            0 => Ok(CompressionType::None),
            1 => Ok(CompressionType::Snappy),
            2 => Ok(CompressionType::LZ4),
            3 => Ok(CompressionType::Zstd),
            4 => Ok(CompressionType::Gzip),
            _ => Err(DbError::InvalidCompressionType),
        }
    }
}
