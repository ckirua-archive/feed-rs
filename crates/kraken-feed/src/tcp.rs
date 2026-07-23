use serde::{de::DeserializeOwned, Serialize};
use std::io;
use thiserror::Error;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};

pub const DEFAULT_MAX_FRAME_LEN: usize = 64 * 1024 * 1024;
#[derive(Debug,Error)]
pub enum FrameError { #[error("I/O: {0}")] Io(#[from] io::Error), #[error("encode: {0}")] Encode(#[from] rmp_serde::encode::Error), #[error("decode: {0}")] Decode(#[from] rmp_serde::decode::Error), #[error("frame too large: {length} > {maximum}")] FrameTooLarge{length:usize,maximum:usize}, #[error("unexpected EOF")] UnexpectedEof }
pub fn encode_named<T:Serialize>(value:&T)->Result<Vec<u8>,FrameError>{encode_named_with_max(value,DEFAULT_MAX_FRAME_LEN)}
pub fn encode_named_with_max<T:Serialize>(value:&T,max:usize)->Result<Vec<u8>,FrameError>{let p=rmp_serde::to_vec_named(value)?; if p.is_empty()||p.len()>max||p.len()>u32::MAX as usize{return Err(FrameError::FrameTooLarge{length:p.len(),maximum:max.min(u32::MAX as usize)})};let mut out=Vec::with_capacity(4+p.len());out.extend_from_slice(&(p.len() as u32).to_be_bytes());out.extend_from_slice(&p);Ok(out)}
pub fn decode<T:DeserializeOwned>(payload:&[u8])->Result<T,FrameError>{Ok(rmp_serde::from_slice(payload)?)}
pub fn decode_named<T:DeserializeOwned>(payload:&[u8])->Result<T,FrameError>{decode(payload)}
pub async fn read_frame<R:AsyncRead+Unpin>(reader:&mut R)->Result<Option<Vec<u8>>,FrameError>{read_frame_with_max(reader,DEFAULT_MAX_FRAME_LEN).await}
pub async fn read_frame_with_max<R:AsyncRead+Unpin>(reader:&mut R,max:usize)->Result<Option<Vec<u8>>,FrameError>{let mut h=[0;4];let mut got=0;while got<4{let n=reader.read(&mut h[got..]).await?;if n==0{if got==0{return Ok(None)}return Err(FrameError::UnexpectedEof)}got+=n}let len=u32::from_be_bytes(h)as usize;if len==0||len>max{return Err(FrameError::FrameTooLarge{length:len,maximum:max})}let mut p=vec![0;len];reader.read_exact(&mut p).await?;Ok(Some(p))}
pub async fn read_named<R:AsyncRead+Unpin,T:DeserializeOwned>(reader:&mut R)->Result<Option<T>,FrameError>{read_named_with_max(reader,DEFAULT_MAX_FRAME_LEN).await}
pub async fn read_named_with_max<R:AsyncRead+Unpin,T:DeserializeOwned>(reader:&mut R,max:usize)->Result<Option<T>,FrameError>{Ok(read_frame_with_max(reader,max).await?.map(|p|decode(&p)).transpose()?)}
pub async fn write_frame<W:AsyncWrite+Unpin>(writer:&mut W,payload:&[u8])->Result<(),FrameError>{write_frame_with_max(writer,payload,DEFAULT_MAX_FRAME_LEN).await}
pub async fn write_frame_with_max<W:AsyncWrite+Unpin>(writer:&mut W,payload:&[u8],max:usize)->Result<(),FrameError>{if payload.is_empty()||payload.len()>max||payload.len()>u32::MAX as usize{return Err(FrameError::FrameTooLarge{length:payload.len(),maximum:max})}writer.write_all(&(payload.len()as u32).to_be_bytes()).await?;writer.write_all(payload).await?;writer.flush().await?;Ok(())}
pub async fn write_named<W:AsyncWrite+Unpin,T:Serialize>(writer:&mut W,value:&T)->Result<(),FrameError>{write_named_with_max(writer,value,DEFAULT_MAX_FRAME_LEN).await}
pub async fn write_named_with_max<W:AsyncWrite+Unpin,T:Serialize>(writer:&mut W,value:&T,max:usize)->Result<(),FrameError>{let p=rmp_serde::to_vec_named(value)?;write_frame_with_max(writer,&p,max).await}
pub fn encode<T:Serialize>(value:&T)->Result<Vec<u8>,FrameError>{encode_named(value)}
