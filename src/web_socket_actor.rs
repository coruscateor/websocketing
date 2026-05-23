
use act_rs_tokio::{impl_task_actor, impl_task_actor_flexible};

use libsync::{crossbeam_queue::mpmc::array_queue::io_channels::{io_channel_both, IOClient, IOServer}};

use async_tungstenite::{WebSocketSender, WebSocketStream, tokio::{TokioAdapter, connect_async}, tungstenite::{Error, Message}};

use crate::{WebSocketActorInputMessage, WebSocketActorOutputMessage, WebSocketReaderActorInputMessage, WebSocketReaderActorOutputMessage};

use highly_sendable::{ConnectionMessage, ConnectionStateId, text::SendableText};

use pastey::paste;

use tokio::{net::TcpStream, select, task::JoinHandle};

use act_rs::{ActorFlow, impl_pre_and_post_run_async, impl_pre_run_flow_and_post_run_async};

use some_more_options::Thing;

//use futures_util::io::{self, AsyncReadExt, AsyncWriteExt};

//use futures_util::StreamExt;

//use tokio::io::{AsyncRead, AsyncWrite};

use crate::WebSocketReaderActorState;

//use tokio

pub struct WebSocketActorState
{

    io_server: IOServer<ConnectionMessage<WebSocketActorInputMessage>, ConnectionMessage<WebSocketActorOutputMessage>>,
    reader_io_client: IOClient<ConnectionMessage<WebSocketReaderActorInputMessage>, ConnectionMessage<WebSocketReaderActorOutputMessage>>,
    connection_state_id: ConnectionStateId

}

impl WebSocketActorState
{

    pub fn new(io_server: IOServer<ConnectionMessage<WebSocketActorInputMessage>, ConnectionMessage<WebSocketActorOutputMessage>>) -> Self
    {

        let reader_io_client = WebSocketReaderActorState::spawn(io_server.output_sender_ref().clone());

        Self
        {

            io_server,
            reader_io_client,
            connection_state_id: ConnectionStateId::new()

        }

    }

    pub fn spawn() -> IOClient<ConnectionMessage<WebSocketActorInputMessage>, ConnectionMessage<WebSocketActorOutputMessage>>
    {

        let (io_client, io_server) = io_channel_both(50);

        let state = WebSocketActorState::new(io_server);

        WebSocketActor::spawn(state);

        io_client

    }

    impl_pre_run_flow_and_post_run_async!();

    //Parameter should be Self

    pub async fn run_async(&mut self) -> ActorFlow
    {

        if let Ok(message) = self.io_server.input_receiver_ref().recv().await
        {

            //Process message

            self.process_received_input_message(message).await

        }
        else
        {

            ActorFlow::Exit
            
        }
        

    }

    async fn process_received_input_message(&mut self, message: ConnectionMessage<WebSocketActorInputMessage>) -> ActorFlow //InternalConnectionResult<WebSocketWriteHalf> //ConnectionStateMessage<WebSocketClientActorInputMessage> //ConnectedOrOther<WebSocketReadHalf> //WebSocketWriterActorInternalMessage //ContinueOrConnected
    {

        let internal_message = message.take_message();

        match internal_message
        {

            WebSocketActorInputMessage::WebSocket(web_socket) =>
            {

                self.split_then_loop(web_socket).await

                //self.connect_then_loop(url).await

                //ActorFlow::Proceed

            }
            /*
            WebSocketActorInputMessage::NewTcpConnection(url) =>
            {

                self.connect_then_loop(url).await

                //ActorFlow::Proceed

            }
            WebSocketActorInputMessage::TcpStream(tcp_stream) =>
            {

                todo!()

            }
            */
            WebSocketActorInputMessage::Close | WebSocketActorInputMessage::CloseNow | WebSocketActorInputMessage::SendMessage(_) =>
            {

                //Send a "not connected" message.

                self.report_not_connected().await

            }
        
        }

    }

    async fn report_not_connected(&mut self) -> ActorFlow
    {

        let output_message = self.connection_state_id.connection_message(WebSocketActorOutputMessage::NotConnected);

        if let Err(_) = self.io_server.output_sender_ref().send(output_message).await
        {

            return ActorFlow::Exit;

        }

        ActorFlow::Proceed

    }

    async fn split_then_loop(&mut self, mut web_socket: WebSocketStream<TokioAdapter<TcpStream>>) -> ActorFlow 
    {

        loop
        {

            let current_id = self.connection_state_id.next();

            let (write, read) = web_socket.split();

            //Send the read-side to the WebSocketReaderActor

            if let Err(_) = self.reader_io_client.input_sender_ref().send(current_id.connection_message(WebSocketReaderActorInputMessage::WebSocket(read))).await
            {

                return ActorFlow::Exit;

            }

            if let Err(_) = self.io_server.output_sender_ref().send(current_id.connection_message(WebSocketActorOutputMessage::WebSocketEngaged)).await
            {

                return ActorFlow::Exit;

            }

            match self.connected_loop(write).await
            {

                Thing::Some1(actor_flow) =>
                {

                    return actor_flow;

                }
                Thing::Some2(new_web_socket) =>
                {

                    web_socket = new_web_socket;

                }

            }
            
        }

    }

    /*
    async fn connect_then_loop(&mut self, mut url: SendableText) -> ActorFlow 
    {

        //let mut url_str: &str = url.as_str();

        loop
        {

            let url_str: &str = url.as_str();

            let connect_async_res = connect_async(url_str).await;

            match connect_async_res
            {

                Ok((ws_stream, resp)) =>
                {

                    let current_id = self.connection_state_id.next();

                    let (write, read) = ws_stream.split();

                    //Send the response to the actor client

                    if let Err(_) = self.io_server.output_sender_ref().send(current_id.connection_message(WebSocketActorOutputMessage::ConnectionSucceeded(resp))).await
                    {

                        return ActorFlow::Exit;

                    }

                    //Send the read-side to the WebSocketReaderActor

                    if let Err(_) = self.reader_io_client.input_sender_ref().send(current_id.connection_message(WebSocketReaderActorInputMessage::NewConnection(read))).await
                    {

                        return ActorFlow::Exit;

                    }

                    let res = self.connected_loop(write).await;

                    match res
                    {

                        Thing::Some1(actor_flow) =>
                        {

                            return actor_flow;

                        }
                        Thing::Some2(new_url) =>
                        {

                            url = new_url;

                            //Continues with new URL.

                        }

                    }

                }
                Err(err) =>
                {

                    if let Err(_) = self.io_server.output_sender_ref().send(self.connection_state_id.connection_message(WebSocketActorOutputMessage::ConnectionError(err))).await
                    {

                        return ActorFlow::Exit;

                    }

                }

            }

        }

        //ActorFlow::Proceed

    }
    */

    async fn connected_loop(&mut self, mut write: WebSocketSender<TokioAdapter<TcpStream>>) -> Thing<ActorFlow, WebSocketStream<TokioAdapter<TcpStream>>>//SendableText> 
    {

        loop
        {

            //let input_message;

            let res_input = self.io_server.input_receiver_ref().recv(); //.await;

            let res_wsr_output = self.reader_io_client.output_receiver_ref().recv();


            let select_result: Thing<Result<ConnectionMessage<WebSocketReaderActorOutputMessage>, ()>, Result<ConnectionMessage<WebSocketActorInputMessage>, ()>>;

            select!
            {

                biased;

                res = res_wsr_output =>
                {

                    //This select invocation is biased so that the actor will disconnect or change connection when told. 

                    select_result = Thing::Some1(res);

                }
                res = res_input =>
                {

                    //Read from WebSocketReadHalf or FragmentCollectorRead.

                    select_result = Thing::Some2(res);

                }
                else =>
                {

                    //println!("ReadWebSocketActor: The input receiver has definitely closed in this case.");

                    //The input receiver has definitely closed in this case.

                    return Thing::Some1(ActorFlow::Exit);

                }

            }

            match select_result
            {

                Thing::Some1(res_wsar_output) =>
                {

                    if let Ok(wsar_output) = res_wsar_output
                    {

                        let (id, message) = wsar_output.take_id_and_message();

                        //self.connection_state_id = id;

                        if id != self.connection_state_id
                        {

                            continue;

                            //return Thing::Some1(ActorFlow::Proceed);

                        }

                        match message
                        {

                            WebSocketReaderActorOutputMessage::Closing =>
                            {

                                return self.closing_loop(&mut write).await;

                            }
                            WebSocketReaderActorOutputMessage::Closed =>
                            {

                                //Assume the close frame has already been sent

                                if let Err(_) = self.io_server.output_sender_ref().send(self.connection_state_id.connection_message(WebSocketActorOutputMessage::Closed)).await
                                {

                                    return Thing::Some1(ActorFlow::Exit);

                                }

                                return Thing::Some1(ActorFlow::Proceed);

                            }
                            
                        }

                    }
                    else
                    {

                        return Thing::Some1(ActorFlow::Exit);
                        
                    }
                    
                }
                Thing::Some2(res_input_message) =>
                {

                    match res_input_message
                    {

                        Ok(input_message) =>
                        {

                            let (id, message) = input_message.take_id_and_message();

                            match message
                            {

                                WebSocketActorInputMessage::WebSocket(web_socket) =>
                                {

                                    return Thing::Some2(web_socket);

                                }
                                /*
                                WebSocketActorInputMessage::NewTcpConnection(sendable_text) =>
                                {

                                    return Thing::Some2(sendable_text);

                                }
                                WebSocketActorInputMessage::TcpStream(tcp_stream) =>
                                {

                                    todo!()

                                }
                                */
                                WebSocketActorInputMessage::Close =>
                                {

                                    //Send Close message

                                    let current_id = self.connection_state_id.next();

                                    if let Err(_) = self.reader_io_client.input_sender_ref().send(current_id.connection_message(WebSocketReaderActorInputMessage::Close)).await //DisconnectNow)).await
                                    {

                                        return Thing::Some1(ActorFlow::Exit);

                                    }

                                    return self.close(&mut write).await;

                                    //Maybe notify the WebSocketReaderActor to disconnect now?

                                    //return Thing::Some1(actor_flow);

                                    //let res = write.close(None).await;

                                }
                                WebSocketActorInputMessage::CloseNow =>
                                {

                                    //Notify the WebSocketReaderActor to disconnect now.

                                    let current_id = self.connection_state_id.next();

                                    if let Err(_) = self.reader_io_client.input_sender_ref().send(current_id.connection_message(WebSocketReaderActorInputMessage::CloseNow)).await //DisconnectNow)).await
                                    {

                                        return Thing::Some1(ActorFlow::Exit);

                                    }

                                    return Thing::Some1(ActorFlow::Proceed);

                                }
                                WebSocketActorInputMessage::SendMessage(message) =>
                                {

                                    if self.connection_state_id == id
                                    {

                                        //Ignore messages with the wrong id number.

                                        continue;

                                    }

                                    let is_close = message.is_close();

                                    if let Err(err) = write.send(message).await
                                    {

                                        let actor_flow = self.connection_error(err).await;

                                        return Thing::Some1(actor_flow);

                                    }

                                    if is_close
                                    {

                                        /*
                                        if let Err(_) = self.io_server.output_sender_ref().send(self.connection_state_id.connection_message(WebSocketActorOutputMessage::Closing)).await
                                        {

                                            return Thing::Some1(ActorFlow::Exit);

                                        }
                                        */

                                        //let current_id = self.connection_state_id.next();

                                        if let Err(_) = self.reader_io_client.input_sender_ref().send(self.connection_state_id.connection_message(WebSocketReaderActorInputMessage::Close)).await //DisconnectNow)).await
                                        {

                                            return Thing::Some1(ActorFlow::Exit);

                                        }

                                        return self.closing_loop(&mut write).await;

                                    }

                                }

                            }

                        }
                        Err(_) =>
                        {

                            return Thing::Some1(ActorFlow::Exit);

                        }
                            

                    }

                }

            }

        }

    }

    async fn close(&mut self, write: &mut WebSocketSender<TokioAdapter<TcpStream>>) -> Thing<ActorFlow, WebSocketStream<TokioAdapter<TcpStream>>> //ActorFlow
    {

        /*
        if let Err(_) = self.io_server.output_sender_ref().send(self.connection_state_id.connection_message(WebSocketActorOutputMessage::Closing)).await
        {

            return Thing::Some1(ActorFlow::Exit);

        } 
        */

        //A new connection-state necessitates an new connection-state id.

        //let current_id = self.connection_state_id.next();

        if let Err(err) = write.close(None).await
        {

            if let Err(_) = self.io_server.output_sender_ref().send(self.connection_state_id.next().connection_message(WebSocketActorOutputMessage::ConnectionError(err))).await
            {

                return Thing::Some1(ActorFlow::Exit);

            }

        }

        if let Err(_) = self.reader_io_client.input_sender_ref().send(self.connection_state_id.connection_message(WebSocketReaderActorInputMessage::Close)).await
        {

            return Thing::Some1(ActorFlow::Exit);

        }

        self.closing_loop(write).await

        //ActorFlow::Proceed

    }

    async fn closing_loop(&mut self, write: &mut WebSocketSender<TokioAdapter<TcpStream>>) -> Thing<ActorFlow, WebSocketStream<TokioAdapter<TcpStream>>>
    {

        if let Err(_) = self.io_server.output_sender_ref().send(self.connection_state_id.connection_message(WebSocketActorOutputMessage::Closing)).await
        {

            return Thing::Some1(ActorFlow::Exit);

        }

        loop
        {

            //let input_message;

            let res_reader_output_message= self.reader_io_client.output_receiver_ref().recv();

            let res_input_message = self.io_server.input_receiver_ref().recv();

            let select_result: Thing<Result<ConnectionMessage<WebSocketReaderActorOutputMessage>, ()>, Result<ConnectionMessage<WebSocketActorInputMessage>, ()>>;

            select!
            {

                biased;

                res = res_reader_output_message =>
                {

                    //This select invocation is biased so that the actor will disconnect or change connection when told. 

                    select_result = Thing::Some1(res);

                }
                res = res_input_message =>
                {

                    //Read from WebSocketReadHalf or FragmentCollectorRead.

                    select_result = Thing::Some2(res);

                }
                else =>
                {

                    //println!("ReadWebSocketActor: The input receiver has definitely closed in this case.");

                    //The input receiver has definitely closed in this case.

                    return Thing::Some1(ActorFlow::Exit);

                }

            }

            match select_result
            {

                Thing::Some1(res_reader_output_message) =>
                {

                    match res_reader_output_message
                    {

                        Ok(res) =>
                        {

                            let (id, message) = res.take_id_and_message();

                            if message == WebSocketReaderActorOutputMessage::Closed
                            {

                                self.connection_state_id = id;

                                //Notify the actor-user that the connection is closed.
                                
                                if let Err(_) = self.io_server.output_sender_ref().send(self.connection_state_id.connection_message(WebSocketActorOutputMessage::Closed)).await
                                {

                                    return Thing::Some1(ActorFlow::Exit);

                                }

                                return Thing::Some1(ActorFlow::Proceed);

                            }

                        }
                        Err(_err) =>
                        {

                            return Thing::Some1(ActorFlow::Exit);
                            
                        }

                    }

                    /*
                    if let Err(_) = self.reader_io_client.input_sender_ref().send(self.connection_state_id.connection_message(WebSocketReaderActorInputMessage::Close)).await
                    {

                        return Thing::Some1(ActorFlow::Exit);

                    }
                    */

                }
                Thing::Some2(res_input_message) =>
                {


                    match res_input_message
                    {

                        Ok(input_message) =>
                        {

                            let (id, message) = input_message.take_id_and_message();

                            match message
                            {

                                WebSocketActorInputMessage::WebSocket(web_socket) =>
                                {

                                    return Thing::Some2(web_socket);

                                }

                                WebSocketActorInputMessage::Close |
                                WebSocketActorInputMessage::CloseNow =>
                                {

                                    if let Err(_) = self.reader_io_client.input_sender_ref().send(self.connection_state_id.connection_message(WebSocketReaderActorInputMessage::CloseNow)).await
                                    {

                                        return Thing::Some1(ActorFlow::Exit);

                                    }

                                    return Thing::Some1(ActorFlow::Proceed);

                                }
                                WebSocketActorInputMessage::SendMessage(message) =>
                                {

                                    if self.connection_state_id == id
                                    {

                                        //Ignore messages with the wrong id number.

                                        continue;

                                    }

                                    if let Err(err) = write.send(message).await
                                    {

                                        let actor_flow = self.connection_error(err).await;

                                        return Thing::Some1(actor_flow);

                                    }

                                }

                            }

                        }
                        Err(_) =>
                        {

                            return Thing::Some1(ActorFlow::Exit);

                        }

                    }

                }
            }

        }

    }

    async fn connection_error(&mut self, error: Error) -> ActorFlow
    {

        if let Err(_) = self.reader_io_client.input_sender_ref().send(self.connection_state_id.connection_message(WebSocketReaderActorInputMessage::Close)).await
        {

            return ActorFlow::Exit;

        }

        //A new connection-state necessitates an new connection-state id.

        let current_id = self.connection_state_id.next();

        if let Err(_) = self.io_server.output_sender_ref().send(current_id.connection_message(WebSocketActorOutputMessage::ConnectionError(error))).await
        {

            return ActorFlow::Exit;

        }

        ActorFlow::Proceed

    }

}

impl_task_actor_flexible!(WebSocketActor);

