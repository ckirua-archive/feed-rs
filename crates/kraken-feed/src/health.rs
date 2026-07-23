use crate::core::FeedCore;
use serde::Serialize;
use std::sync::Arc;
use tokio::{io::{AsyncReadExt,AsyncWriteExt},net::TcpListener,sync::RwLock};

#[derive(Clone)]
pub struct HealthServer { core: Arc<RwLock<FeedCore>> }
impl HealthServer { pub fn new(core:Arc<RwLock<FeedCore>>)->Self{Self{core}} pub async fn serve(self,listener:TcpListener)->std::io::Result<()> { loop { let (mut stream,_)=listener.accept().await?; let core=self.core.clone(); tokio::spawn(async move { let mut req=[0u8;2048]; let n=match stream.read(&mut req).await{Ok(n)=>n,Err(_)=>return}; let line=String::from_utf8_lossy(&req[..n]); let path=line.split_whitespace().nth(1).unwrap_or("/"); let (status,content_type,body)=match path { "/healthz"=> ("200 OK","application/json",serde_json::to_vec(&serde_json::json!({"status":"ok"})).unwrap()), "/readyz"=>{let ready=core.read().await.is_ready(); if ready {("200 OK","application/json",serde_json::to_vec(&serde_json::json!({"ready":true})).unwrap())}else{("503 Service Unavailable","application/json",serde_json::to_vec(&serde_json::json!({"ready":false})).unwrap())}}, "/metrics"=>{let h=core.read().await.health(); ("200 OK","text/plain; version=0.0.4",format!("kraken_feed_events_total {}\nkraken_feed_unknown_events_total {}\nkraken_feed_ready {}\n",h.events,h.unknown_events,if core.read().await.is_ready(){1}else{0}).into_bytes())}, _=>("404 Not Found","text/plain",b"not found\n".to_vec())}; let response=format!("HTTP/1.1 {status}\r\nContent-Type: {content_type}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",body.len()); let _=stream.write_all(response.as_bytes()).await;let _=stream.write_all(&body).await; }); } } }
#[derive(Clone,Debug,Serialize)] pub struct HealthStatus{pub ready:bool}
