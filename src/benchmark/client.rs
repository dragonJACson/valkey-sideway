//! RDMA client for Valkey benchmark.
//!
//! Encapsulates the RDMA connection setup and data transfer logic.
//!
//! The Valkey RDMA protocol works as follows:
//! 1. Client sends RegisterXferMemory via SEND (contains client's data buffer addr/key)
//! 2. Server sends RegisterXferMemory via SEND (contains server's data buffer addr/key)
//! 3. Client sends commands via RDMA WRITE WITH IMM to server's data buffer
//! 4. Server sends responses via RDMA WRITE WITH IMM to client's data buffer

use std::collections::VecDeque;
use std::net::{IpAddr, SocketAddr};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use log::{debug, info, trace};
use memmap2::MmapMut;
use sideway::ibverbs::AccessFlags;
use sideway::ibverbs::completion::{
    CompletionChannel, GenericCompletionQueue, PollCompletionQueueError, WorkCompletionStatus,
};
use sideway::ibverbs::memory_region::MemoryRegion;
use sideway::ibverbs::protection_domain::ProtectionDomain;
use sideway::ibverbs::queue_pair::{
    GenericQueuePair, PostSendGuard, QueuePair, QueuePairState, SetScatterGatherEntry,
    WorkRequestFlags,
};
use sideway::rdmacm::communication_manager::{
    ConnectionParameter, EventChannel, EventType, Identifier, PortSpace,
};

use crate::benchmark::config::CompletionMode;
use crate::rdma_protocol::{MemoryCommand, ValkeyRdmaOpcode};

// Expected opcode values (from ibverbs)
#[allow(dead_code)]
const IBV_WC_SEND: u32 = 0;
#[allow(dead_code)]
const IBV_WC_RDMA_WRITE: u32 = 1;
const IBV_WC_RECV: u32 = 128;
const IBV_WC_RECV_RDMA_WITH_IMM: u32 = 129;

/// Work request ID masks
const RX_WR_ID_MASK: u64 = 1 << 11;
const TX_WR_ID_MASK: u64 = 1 << 12;

/// Size of control message (MemoryCommand)
const CTRL_MSG_SIZE: usize = 32;

/// Number of receive buffers for control messages
const NUM_CTRL_RX_BUFFERS: usize = 1024;

/// Size of data buffer (for RDMA WRITE data - commands and responses)
/// This is the buffer we register with the server for them to write to
const DATA_BUF_SIZE: usize = 1024 * 1024; // 1MB

/// RDMA client state
pub struct RdmaClient {
    /// Event channel for CM events
    _channel: Arc<EventChannel>,
    /// Connection identifier
    _id: Arc<Identifier>,
    /// Protection domain
    _pd: Arc<ProtectionDomain>,
    /// Completion channel for event-based notification
    comp_channel: Arc<CompletionChannel>,
    /// Completion queue
    cq: GenericCompletionQueue,
    /// Queue pair
    qp: GenericQueuePair,

    /// Control RX buffer - for receiving control messages via SEND
    ctrl_rx_buf: Vec<u8>,
    /// Control RX memory region
    ctrl_rx_mr: Arc<MemoryRegion>,

    /// Control TX buffer - for sending control messages via SEND
    ctrl_tx_buf: MmapMut,
    /// Control TX memory region
    ctrl_tx_mr: Arc<MemoryRegion>,

    /// Data buffer - registered with server, they RDMA WRITE responses here
    /// We also use part of this for RDMA WRITE commands to server
    data_buf: MmapMut,
    /// Data memory region
    data_mr: Arc<MemoryRegion>,

    /// Remote address (server's data buffer base) for RDMA WRITE
    remote_addr: u64,
    /// Remote buffer length
    remote_length: u32,
    /// Remote key for RDMA WRITE
    rkey: u32,
    /// TX offset - current position in remote buffer for writes
    tx_offset: u32,
    /// RX offset - current position in local buffer where server writes responses
    rx_offset: u32,

    /// Connection established flag
    connected: bool,

    /// Pending send completions count
    pending_send_completions: u32,
    /// Pending responses queue (received but not yet consumed)
    pending_responses: VecDeque<Vec<u8>>,
    /// Whether we have received server's memory registration
    has_server_memory: bool,
    /// Number of unacknowledged CQ events
    num_cq_events: u32,
    /// Completion mode (event-based or polling)
    completion_mode: CompletionMode,
}

impl RdmaClient {
    /// Create a new RDMA client and connect to the server.
    pub fn connect(
        host: IpAddr,
        port: u16,
        bind_addr: Option<IpAddr>,
        completion_mode: CompletionMode,
    ) -> Result<Self> {
        info!("Creating RDMA connection to {}:{}", host, port);

        debug!("Creating event channel");
        let channel = EventChannel::new().context("Failed to create event channel")?;

        debug!("Creating CM ID");
        let id = channel
            .create_id(PortSpace::Tcp)
            .context("Failed to create CM ID")?;

        // Resolve address
        let bind = bind_addr.map(|addr| SocketAddr::from((addr, 0)));
        let remote = SocketAddr::from((host, port));

        debug!("Resolving address: bind={:?}, remote={}", bind, remote);
        id.resolve_addr(bind, remote, Duration::from_secs(2))
            .context("Failed to resolve address")?;

        debug!("Waiting for AddressResolved event");
        let event = channel.get_cm_event().context("Failed to get CM event")?;
        debug!("Got CM event: {:?}", event.event_type());
        if event.event_type() != EventType::AddressResolved {
            anyhow::bail!("Expected AddressResolved, got {:?}", event.event_type());
        }

        // Resolve route
        debug!("Resolving route");
        id.resolve_route(Duration::from_secs(2))
            .context("Failed to resolve route")?;

        debug!("Waiting for RouteResolved event");
        let event = channel.get_cm_event().context("Failed to get CM event")?;
        debug!("Got CM event: {:?}", event.event_type());
        if event.event_type() != EventType::RouteResolved {
            anyhow::bail!("Expected RouteResolved, got {:?}", event.event_type());
        }

        // Get device context and create resources
        debug!("Getting device context");
        let ctx = id
            .get_device_context()
            .context("Failed to get device context")?;

        debug!("Allocating protection domain");
        let pd = ctx.alloc_pd().context("Failed to allocate PD")?;

        // Create completion channel for event-based notification
        debug!("Creating completion channel");
        let comp_channel = ctx
            .create_comp_channel()
            .context("Failed to create completion channel")?;

        debug!("Creating completion queue with completion channel");
        let mut cq_builder = ctx.create_cq_builder();
        cq_builder
            .setup_cqe(4096)
            .setup_comp_channel(&comp_channel, 0);
        let cq = cq_builder.build_ex().context("Failed to create CQ")?;
        let cq_handle = GenericCompletionQueue::from(cq);

        // Request initial notification
        cq_handle
            .req_notify_cq(false)
            .context("Failed to request CQ notification")?;

        debug!("Creating queue pair");
        let mut qp_builder = pd.create_qp_builder();
        qp_builder
            .setup_max_send_wr(1024)
            .setup_max_send_sge(16)
            .setup_max_recv_wr(NUM_CTRL_RX_BUFFERS as u32)
            .setup_max_recv_sge(16)
            .setup_send_cq(cq_handle.clone())
            .setup_recv_cq(cq_handle.clone());

        let mut qp = qp_builder.build_ex().context("Failed to create QP")?;
        debug!("Created QP with number {}", qp.qp_number());

        // Connect
        debug!("Initiating connection");
        let mut param = ConnectionParameter::default();
        param.setup_qp_number(qp.qp_number());

        id.connect(param).context("Failed to initiate connection")?;

        debug!("Waiting for ConnectResponse event");
        let event = channel.get_cm_event().context("Failed to get CM event")?;
        debug!("Got CM event: {:?}", event.event_type());
        if event.event_type() != EventType::ConnectResponse {
            anyhow::bail!("Expected ConnectResponse, got {:?}", event.event_type());
        }

        // Transition QP to RTS
        debug!("Transitioning QP to INIT");
        let attr = id.get_qp_attr(QueuePairState::Init)?;
        qp.modify(&attr)?;

        debug!("Transitioning QP to RTR");
        let attr = id.get_qp_attr(QueuePairState::ReadyToReceive)?;
        qp.modify(&attr)?;

        debug!("Transitioning QP to RTS");
        let attr = id.get_qp_attr(QueuePairState::ReadyToSend)?;
        qp.modify(&attr)?;

        debug!("Establishing connection");
        id.establish().context("Failed to establish connection")?;
        info!("Connection established");

        // Allocate and register buffers

        // Control RX buffer - for receiving RegisterXferMemory etc via SEND
        let ctrl_rx_buf = vec![0u8; NUM_CTRL_RX_BUFFERS * CTRL_MSG_SIZE];
        let ctrl_rx_mr = unsafe {
            pd.reg_mr(
                ctrl_rx_buf.as_ptr() as usize,
                ctrl_rx_buf.len(),
                AccessFlags::LocalWrite,
            )
        }
        .context("Failed to register ctrl RX MR")?;
        info!(
            "Ctrl RX MR: addr=0x{:x}, len={}, lkey={}",
            ctrl_rx_mr.get_ptr(),
            ctrl_rx_mr.region_len(),
            ctrl_rx_mr.lkey()
        );

        // Control TX buffer - for sending RegisterXferMemory etc via SEND
        let ctrl_tx_buf = MmapMut::map_anon(CTRL_MSG_SIZE * 16)?;
        let ctrl_tx_mr = unsafe {
            pd.reg_mr(
                ctrl_tx_buf.as_ptr() as usize,
                ctrl_tx_buf.len(),
                AccessFlags::LocalWrite,
            )
        }
        .context("Failed to register ctrl TX MR")?;
        info!(
            "Ctrl TX MR: addr=0x{:x}, len={}, lkey={}",
            ctrl_tx_mr.get_ptr(),
            ctrl_tx_mr.region_len(),
            ctrl_tx_mr.lkey()
        );

        // Data buffer - this is registered with server for RDMA WRITE
        // First half: we use for sending commands to server
        // Second half (or all of it): server writes responses here
        let data_buf = MmapMut::map_anon(DATA_BUF_SIZE)?;
        let data_mr = unsafe {
            pd.reg_mr(
                data_buf.as_ptr() as usize,
                data_buf.len(),
                AccessFlags::LocalWrite | AccessFlags::RemoteWrite | AccessFlags::RemoteRead,
            )
        }
        .context("Failed to register data MR")?;
        info!(
            "Data MR: addr=0x{:x}, len={}, lkey={}, rkey={}",
            data_mr.get_ptr(),
            data_mr.region_len(),
            data_mr.lkey(),
            data_mr.rkey()
        );

        // Convert to GenericQueuePair
        let mut qp: GenericQueuePair = qp.into();

        // Post receive buffers for control messages
        debug!("Posting {} control receive buffers", NUM_CTRL_RX_BUFFERS);
        for i in 0..NUM_CTRL_RX_BUFFERS {
            let mut recv_handle = qp.start_post_recv();
            let wr_handle = recv_handle.construct_wr(RX_WR_ID_MASK | i as u64);
            unsafe {
                wr_handle.setup_sge(
                    ctrl_rx_mr.lkey(),
                    (ctrl_rx_mr.get_ptr() + CTRL_MSG_SIZE * i) as u64,
                    CTRL_MSG_SIZE as u32,
                );
            }
            recv_handle.post().context("Failed to post receive")?;
        }
        debug!("Posted control receive buffers");

        let mut client = Self {
            _channel: channel,
            _id: id,
            _pd: pd,
            comp_channel,
            cq: cq_handle,
            qp,
            ctrl_rx_buf,
            ctrl_rx_mr,
            ctrl_tx_buf,
            ctrl_tx_mr,
            data_buf,
            data_mr,
            remote_addr: 0,
            remote_length: 0,
            rkey: 0,
            tx_offset: 0,
            rx_offset: 0,
            connected: false,
            pending_send_completions: 0,
            pending_responses: VecDeque::new(),
            has_server_memory: false,
            num_cq_events: 0,
            completion_mode,
        };

        // Register our data buffer with the server
        info!("Registering data buffer with server");
        client.post_register_xfer_memory()?;

        // Wait for our send to complete and server's memory registration
        info!("Waiting for handshake to complete");
        while client.pending_send_completions > 0 || !client.has_server_memory {
            client.wait_completions()?;
            client.poll_cq()?;
        }

        info!(
            "Server data buffer: remote_addr=0x{:x}, rkey={}",
            client.remote_addr, client.rkey
        );

        client.connected = true;
        info!("Client fully connected and ready");
        Ok(client)
    }

    /// Wait for completions based on the configured completion mode.
    ///
    /// - Event mode: block on completion channel until CQ event arrives.
    /// - Polling mode: no-op (caller busy-loops via poll_cq).
    fn wait_completions(&mut self) -> Result<()> {
        if self.completion_mode == CompletionMode::Event {
            let _event_cq = self
                .comp_channel
                .get_cq_event()
                .context("Failed to get CQ event")?;
            self.num_cq_events += 1;

            self.cq
                .req_notify_cq(false)
                .context("Failed to request CQ notification")?;
        }
        Ok(())
    }

    /// Post RegisterXferMemory command to server (register/re-register our RX buffer).
    /// This resets rx_offset to 0 and tells the server about our buffer.
    fn post_register_xfer_memory(&mut self) -> Result<()> {
        let mem_cmd = MemoryCommand::view_mut(&mut self.ctrl_tx_buf[..CTRL_MSG_SIZE])
            .map_err(|e| anyhow::anyhow!("Failed to create MemoryCommand: {:?}", e))?;

        mem_cmd
            .opcode
            .set(ValkeyRdmaOpcode::RegisterXferMemory as u16);
        mem_cmd.addr.set(self.data_mr.get_ptr() as u64);
        mem_cmd.length.set(self.data_mr.region_len() as u32);
        mem_cmd.key.set(self.data_mr.rkey());

        trace!(
            "Posting RegisterXferMemory: addr=0x{:x}, length={}, key={}",
            self.data_mr.get_ptr(),
            self.data_mr.region_len(),
            self.data_mr.rkey()
        );

        // Reset RX offset
        self.rx_offset = 0;

        // Send via SEND operation
        let mut send_handle = self.qp.start_post_send();
        let wr_handle = send_handle.construct_wr(TX_WR_ID_MASK, WorkRequestFlags::Signaled);
        unsafe {
            let send = wr_handle.setup_send();
            send.setup_sge(
                self.ctrl_tx_mr.lkey(),
                self.ctrl_tx_mr.get_ptr() as u64,
                CTRL_MSG_SIZE as u32,
            );
        }
        send_handle.post().context("Failed to post send")?;
        self.pending_send_completions += 1;

        Ok(())
    }

    /// Repost a control receive buffer.
    fn repost_ctrl_receive(&mut self, index: usize) -> Result<()> {
        let mut recv_handle = self.qp.start_post_recv();
        let wr_handle = recv_handle.construct_wr(RX_WR_ID_MASK | index as u64);
        unsafe {
            wr_handle.setup_sge(
                self.ctrl_rx_mr.lkey(),
                (self.ctrl_rx_mr.get_ptr() + CTRL_MSG_SIZE * index) as u64,
                CTRL_MSG_SIZE as u32,
            );
        }
        recv_handle.post().context("Failed to repost receive")?;
        Ok(())
    }

    /// Single entry point for polling CQ and handling all completion types.
    /// This processes all available completions and updates internal state.
    fn poll_cq(&mut self) -> Result<()> {
        let mut to_repost = Vec::new();

        loop {
            match self.cq.start_poll() {
                Ok(mut poller) => {
                    for wc in poller.by_ref() {
                        let status = wc.status();
                        let wr_id = wc.wr_id();
                        let opcode = wc.opcode();

                        if status != WorkCompletionStatus::Success as u32 {
                            anyhow::bail!(
                                "Completion failed: status={} ({:?}), opcode={}, wr_id=0x{:x}",
                                status,
                                WorkCompletionStatus::from(status),
                                opcode,
                                wr_id
                            );
                        }

                        match opcode {
                            IBV_WC_RECV_RDMA_WITH_IMM => {
                                // Response from server via RDMA WRITE WITH IMM
                                let data_len = wc.imm_data().swap_bytes() as usize;
                                let rx_start = self.rx_offset as usize;
                                let resp_data =
                                    self.data_buf[rx_start..rx_start + data_len].to_vec();

                                trace!(
                                    "CQ: RECV_RDMA_WITH_IMM len={}, rx_offset={}, preview={:?}",
                                    data_len,
                                    rx_start,
                                    String::from_utf8_lossy(&resp_data[..data_len.min(64)])
                                );

                                self.rx_offset += data_len as u32;
                                self.pending_responses.push_back(resp_data);

                                let index = (wr_id & 0x3FF) as usize;
                                to_repost.push(index);
                            }
                            IBV_WC_RECV => {
                                // Control message from server (RegisterXferMemory, Keepalive, etc.)
                                let index = (wr_id & 0x3FF) as usize;
                                let offset = index * CTRL_MSG_SIZE;
                                let data = &self.ctrl_rx_buf[offset..offset + CTRL_MSG_SIZE];

                                if let Ok(rdma_opcode) = ValkeyRdmaOpcode::view(&data[..2]) {
                                    match rdma_opcode {
                                        ValkeyRdmaOpcode::RegisterXferMemory => {
                                            if let Ok(cmd) = MemoryCommand::view(data) {
                                                trace!(
                                                    "CQ: RECV RegisterXferMemory: addr=0x{:x}, length={}, key={}",
                                                    cmd.addr.get(),
                                                    cmd.length.get(),
                                                    cmd.key.get()
                                                );
                                                self.remote_addr = cmd.addr.get();
                                                self.remote_length = cmd.length.get();
                                                self.rkey = cmd.key.get();
                                                self.tx_offset = 0;
                                                self.has_server_memory = true;
                                            }
                                        }
                                        ValkeyRdmaOpcode::Keepalive => {
                                            trace!("CQ: RECV Keepalive");
                                        }
                                        _ => {
                                            trace!("CQ: RECV unknown opcode {:?}", rdma_opcode);
                                        }
                                    }
                                }

                                to_repost.push(index);
                            }
                            _ => {
                                // TX completions (SEND, RDMA_WRITE)
                                if wr_id & TX_WR_ID_MASK != 0 {
                                    trace!("CQ: TX completion wr_id=0x{:x}", wr_id);
                                    if self.pending_send_completions > 0 {
                                        self.pending_send_completions -= 1;
                                    }
                                }
                            }
                        }
                    }
                }
                Err(PollCompletionQueueError::CompletionQueueEmpty) => {
                    // CQ is empty, done polling
                    break;
                }
                Err(e) => {
                    anyhow::bail!("Failed to poll CQ: {:?}", e);
                }
            }
        }

        // Repost receive buffers
        for index in to_repost {
            self.repost_ctrl_receive(index)?;
        }

        // Check if we need to re-register RX buffer (buffer full)
        if self.rx_offset as usize >= DATA_BUF_SIZE {
            trace!("RX buffer full, re-registering memory with server");
            self.post_register_xfer_memory()?;
        }

        Ok(())
    }

    /// Post an RDMA WRITE WITH IMM command to the server.
    fn post_write_imm(&mut self, data: &[u8], offset: u32) -> Result<()> {
        let local_offset = offset as usize;
        let remote_addr_with_offset = self.remote_addr + offset as u64;
        let len = data.len() as u32;

        // Copy data to our local buffer
        self.data_buf[local_offset..local_offset + data.len()].copy_from_slice(data);

        // Post RDMA WRITE WITH IMM
        let mut send_handle = self.qp.start_post_send();
        let wr_handle = send_handle.construct_wr(TX_WR_ID_MASK | 1, WorkRequestFlags::Signaled);
        unsafe {
            let write = wr_handle.setup_write_imm(
                self.rkey,
                remote_addr_with_offset,
                len.swap_bytes(), // immediate data = length in network order
            );
            write.setup_sge(
                self.data_mr.lkey(),
                (self.data_mr.get_ptr() + local_offset) as u64,
                len,
            );
        }
        send_handle.post().context("Failed to post RDMA write")?;
        self.pending_send_completions += 1;

        trace!(
            "Posted RDMA WRITE: remote_addr=0x{:x}, len={}",
            remote_addr_with_offset, len
        );

        Ok(())
    }

    /// Send a command and wait for response.
    pub fn execute(&mut self, command: &[u8]) -> Result<Vec<u8>> {
        if !self.connected {
            anyhow::bail!("Client not connected");
        }

        let cmd_len = command.len() as u32;
        if cmd_len as usize > DATA_BUF_SIZE / 2 {
            anyhow::bail!("Command too large: {} bytes", cmd_len);
        }

        let mut wrote: u32 = 0;

        // Write loop - may need to split message if buffer wraps around
        while wrote < cmd_len {
            // If buffer is full, wait for new memory registration from server
            while self.tx_offset >= self.remote_length {
                self.wait_completions()?;
                self.poll_cq()?;
            }

            // Calculate how much we can write: min(remaining_space, remaining_data)
            let remaining_space = self.remote_length - self.tx_offset;
            let remaining_data = cmd_len - wrote;
            let to_write = remaining_space.min(remaining_data);

            // Post this chunk
            let data_start = wrote as usize;
            let data_end = data_start + to_write as usize;
            self.post_write_imm(&command[data_start..data_end], self.tx_offset)?;

            // Update offsets
            self.tx_offset += to_write;
            wrote += to_write;
        }

        // Wait for response
        while self.pending_responses.is_empty() {
            self.wait_completions()?;
            self.poll_cq()?;
        }

        // Drain any remaining send completions (best effort, don't block)
        if self.pending_send_completions > 0 {
            self.poll_cq()?;
        }

        Ok(self.pending_responses.pop_front().unwrap())
    }

    /// Check if connected.
    #[allow(dead_code)]
    pub fn is_connected(&self) -> bool {
        self.connected
    }
}

impl Drop for RdmaClient {
    fn drop(&mut self) {
        // Acknowledge all CQ events before cleanup
        if self.num_cq_events > 0 {
            self.cq.ack_events(self.num_cq_events);
        }
    }
}
