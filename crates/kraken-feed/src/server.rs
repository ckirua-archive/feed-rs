use crate::{core::FeedCore, tcp::write_named};
use kraken_types::FeedEvent;
use std::sync::Arc;
use tokio::{net::{TcpListener,TcpStream},sync::{broadcast,RwLock}};

#[derive(Clone)]
pub struct FeedServer { tx:broadcast::Sender<FeedEvent>, _core:Arc<RwLock<FeedCore>>, max_frame:usize }
impl FeedServer {
    pub fn new(core:Arc<RwLock<FeedCore>>)->Self { let (tx,_)=broadcast::channel(4096); Self{tx,_core:core,max_frame:crate::tcp::DEFAULT_MAX_FRAME_LEN} }
    pub fn with_max_frame(mut self,max:usize)->Self { self.max_frame=max; self }
    pub fn sender(&self)->broadcast::Sender<FeedEvent>{self.tx.clone()}
    pub fn publish(&self,event:FeedEvent){let _=self.tx.send(event);}
    pub async fn serve(self,listener:TcpListener)->std::io::Result<()> { loop { let (stream,_)=listener.accept().await?; let rx=self.tx.subscribe(); let max=self.max_frame; tokio::spawn(handle_client(stream,rx,max)); } }
}
async fn handle_client(mut stream:TcpStream,mut rx:broadcast::Receiver<FeedEvent>,max:usize){ while let Ok(event)=rx.recv().await { if write_named(&mut stream,&event).await.is_err(){break;} if max==0{break;} } }
