#[cfg(test)]
mod tests {
    use std::time::Duration;
    use tokio::time;
    use tokio_stream::StreamExt;
    use bytes::Bytes;
    use serde::{Serialize, Deserialize};

    use iroh::Endpoint;
    use iroh::endpoint::presets::Minimal;
    use iroh::protocol::Router;
    use iroh_gossip::net::{Gossip, GOSSIP_ALPN};
    use iroh_gossip::api::Event;
    use iroh_gossip::proto::TopicId;
    use iroh::EndpointAddr;

    /// A mock representation of a raw audio stem chunk
    #[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
    pub struct StemPacket {
        pub track_id: String,
        pub stem_name: String,
        pub chunk_index: u32,
        pub total_chunks: u32,
        // In a real app, this would be a large array of f32 or bytes representing PCM audio
        pub raw_pcm_data: Vec<u8>, 
    }
    
    // Helper function to build a node (Endpoint + Gossip router)
    async fn build_node() -> (Endpoint, Gossip, iroh::address_lookup::memory::MemoryLookup, Router) {
        // Create an Endpoint bound to localhost on an ephemeral port (0)
        // This allows multiple nodes to run on the same machine without port conflicts.
        // We use the Minimal preset which provides basic local connectivity suitable for a local test swarm.
        let memory_lookup = iroh::address_lookup::memory::MemoryLookup::new();
        let endpoint = Endpoint::builder(Minimal)
            .address_lookup(memory_lookup.clone())
            .bind()
            .await
            .expect("Failed to bind endpoint");

        // Create the Gossip instance
        let gossip = Gossip::builder().spawn(endpoint.clone());

        // Initialize the Router, which routes incoming connections based on ALPN protocols
        let router = Router::builder(endpoint.clone())
            .accept(GOSSIP_ALPN, gossip.clone())
            .spawn();

        (endpoint, gossip, memory_lookup, router)
    }

    #[tokio::test]
    async fn test_local_p2p_swarm() {
        // 1. Initialize the Broadcaster and Listeners
        let (broadcaster_ep, broadcaster_gossip, _b_ml, _b_router) = build_node().await;
        let (listener_1_ep, listener_1_gossip, l1_ml, _l1_router) = build_node().await;
        let (listener_2_ep, listener_2_gossip, l2_ml, _l2_router) = build_node().await;
        println!("🚀 Successfully built 3 local iroh nodes (1 Broadcaster, 2 Listeners).");

        // 2. The Broadcaster creates a new Gossip Topic
        let topic = TopicId::from_bytes([1u8; 32]); // Use a fixed 32-byte array for the topic ID

        // Retrieve the Broadcaster's Node Id (EndpointId/PublicKey) to bootstrap the Listeners
        let broadcaster_id = broadcaster_ep.id();
        let broadcaster_addr = broadcaster_ep.addr(); // get the full NodeAddr (ID + socket address)
        println!("📡 Broadcaster ID generated: {:?}", broadcaster_id);

        // Add the broadcaster's address to the listeners' memory lookup so they know how to dial it
        l1_ml.add_endpoint_info(broadcaster_addr.clone());
        l2_ml.add_endpoint_info(broadcaster_addr.clone());
        
        // 3. Broadcaster subscribes to the topic
        // It bootstraps with an empty list because it's the first node in the swarm for this topic
        let mut broadcaster_topic = broadcaster_gossip.subscribe(topic, vec![])
            .await
            .expect("Broadcaster failed to join topic");
        println!("✅ Broadcaster successfully initialized and joined the topic.");

        // 4. Listeners subscribe to the topic, using the Broadcaster's ID to bootstrap into the swarm
        let mut l1_topic = listener_1_gossip.subscribe(topic, vec![broadcaster_id])
            .await
            .expect("Listener 1 failed to join topic");
            
        let mut l2_topic = listener_2_gossip.subscribe(topic, vec![broadcaster_id])
            .await
            .expect("Listener 2 failed to join topic");

        // Wait for listeners to join the swarm properly (ensuring connections are established)
        l1_topic.joined().await.expect("L1 failed to join the swarm completely");
        l2_topic.joined().await.expect("L2 failed to join the swarm completely");
        println!("🔗 Both Listeners successfully connected to the Broadcaster's mesh network!");

        // 5. Broadcaster sends the mock track metadata payload
        let payload = Bytes::from("Now Playing: Industrial Rock Stem_01");
        println!("📤 Broadcaster is sending the payload: {:?}", std::str::from_utf8(&payload).unwrap());
        broadcaster_topic.broadcast(payload.clone()).await.expect("Broadcaster failed to send message");

        // 6. Assertions to verify both Listeners receive the exact byte payload
        
        // Wait and receive the event for Listener 1
        let l1_recv = time::timeout(Duration::from_secs(5), l1_topic.next()).await
            .expect("Timeout waiting for message on Listener 1")
            .expect("Stream ended unexpectedly on Listener 1");

        // Wait and receive the event for Listener 2
        let l2_recv = time::timeout(Duration::from_secs(5), l2_topic.next()).await
            .expect("Timeout waiting for message on Listener 2")
            .expect("Stream ended unexpectedly on Listener 2");

        // Extract the payload from the received events
        // The event type we expect is a Received message
        if let Result::Ok(Event::Received(msg)) = l1_recv {
            assert_eq!(msg.content, payload, "Listener 1 received incorrect payload");
            println!("📥 Listener 1 successfully received the payload: {:?}", std::str::from_utf8(&msg.content).unwrap());
        } else {
            panic!("Expected Event::Received for Listener 1, got {:?}", l1_recv);
        }

        if let Result::Ok(Event::Received(msg)) = l2_recv {
            assert_eq!(msg.content, payload, "Listener 2 received incorrect payload");
            println!("📥 Listener 2 successfully received the payload: {:?}", std::str::from_utf8(&msg.content).unwrap());
            println!("🎉 Test completed! All nodes communicated successfully.");
        } else {
            panic!("Expected Event::Received for Listener 2, got {:?}", l2_recv);
        }
    }

    #[tokio::test]
    async fn test_audio_stem_chunking() {
        println!("🚀 Starting Stem Packet Serialization Test...");
        
        // 1. Initialize the Swarm
        let (broadcaster_ep, broadcaster_gossip, _b_ml, _b_router) = build_node().await;
        let (listener_1_ep, listener_1_gossip, l1_ml, _l1_router) = build_node().await;
        let (listener_2_ep, listener_2_gossip, l2_ml, _l2_router) = build_node().await;

        let topic = TopicId::from_bytes([2u8; 32]); // Use a different topic ID for this test
        let broadcaster_id = broadcaster_ep.id();
        let broadcaster_addr = broadcaster_ep.addr();

        // 2. Add Broadcaster Address to Listeners
        l1_ml.add_endpoint_info(broadcaster_addr.clone());
        l2_ml.add_endpoint_info(broadcaster_addr.clone());

        // 3. Form the Mesh Network
        let mut broadcaster_topic = broadcaster_gossip.subscribe(topic, vec![]).await.expect("Join failed");
        let mut l1_topic = listener_1_gossip.subscribe(topic, vec![broadcaster_id]).await.expect("L1 Join failed");
        let mut l2_topic = listener_2_gossip.subscribe(topic, vec![broadcaster_id]).await.expect("L2 Join failed");

        l1_topic.joined().await.expect("L1 failed to fully join");
        l2_topic.joined().await.expect("L2 failed to fully join");

        // 4. Create a mock stem packet (e.g. Bass track, chunk 1 of 100)
        let stem_packet = StemPacket {
            track_id: "industrial_nightmare_v1".to_string(),
            stem_name: "Synth_Bass".to_string(),
            chunk_index: 1,
            total_chunks: 100,
            // Mocking a chunk of PCM audio data (just a sequence of bytes for the test)
            raw_pcm_data: vec![0x10, 0x24, 0x48, 0x96, 0x48, 0x24, 0x10], 
        };

        // 5. Serialize the packet using bincode (highly efficient for binary data streams)
        let serialized_bytes = bincode::serialize(&stem_packet).expect("Failed to serialize stem packet");
        let payload = Bytes::from(serialized_bytes);
        println!("📦 Serialized StemPacket into {} bytes.", payload.len());

        // 6. Broadcast the serialized packet
        broadcaster_topic.broadcast(payload.clone()).await.expect("Broadcast failed");

        // 7. Verify Listeners receive and successfully deserialize the exact packet
        
        // Check Listener 1
        let l1_recv = time::timeout(Duration::from_secs(5), l1_topic.next()).await.expect("Timeout L1").expect("Stream ended L1");
        if let Result::Ok(Event::Received(msg)) = l1_recv {
            let received_packet: StemPacket = bincode::deserialize(&msg.content).expect("L1 failed to deserialize");
            assert_eq!(received_packet, stem_packet, "L1 packet mismatch");
            println!("🎵 Listener 1 successfully reconstructed stem: {} (Chunk {}/{})", received_packet.stem_name, received_packet.chunk_index, received_packet.total_chunks);
        } else {
            panic!("L1 did not receive the packet");
        }

        // Check Listener 2
        let l2_recv = time::timeout(Duration::from_secs(5), l2_topic.next()).await.expect("Timeout L2").expect("Stream ended L2");
        if let Result::Ok(Event::Received(msg)) = l2_recv {
            let received_packet: StemPacket = bincode::deserialize(&msg.content).expect("L2 failed to deserialize");
            assert_eq!(received_packet, stem_packet, "L2 packet mismatch");
            println!("🎵 Listener 2 successfully reconstructed stem: {} (Chunk {}/{})", received_packet.stem_name, received_packet.chunk_index, received_packet.total_chunks);
        } else {
            panic!("L2 did not receive the packet");
        }
        
        println!("🎉 Audio Stem Chunking Test Passed!");
    }
}
