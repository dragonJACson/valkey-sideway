mod rdma_protocol;

use std::{
    mem::size_of,
    net::{IpAddr, SocketAddr},
    pin::Pin,
    str::FromStr,
    time::Duration,
};

use rdma_protocol::MemoryCommand;
use sideway::{
    ibverbs::{
        completion::WorkCompletionStatus, queue_pair::{PostSendGuard, QueuePair, QueuePairState, SetScatterGatherEntry, WorkRequestFlags}, AccessFlags
    },
    rdmacm::communication_manager::{ConnectionParameter, EventChannel, PortSpace},
};

use crate::rdma_protocol::{Net64, Net32};

#[allow(unreachable_code)]
fn main() -> anyhow::Result<()> {
    let mut channel = EventChannel::new()?;

    let id = channel.create_id(PortSpace::Tcp)?;

    let template = MemoryCommand::new_register(0, 0, 0);
    let rx_buf: Pin<Box<Vec<MemoryCommand>>> = Pin::new(Box::new(vec![template; 32]));
    let mut tx_buf: Pin<Box<Vec<MemoryCommand>>> = Pin::new(Box::new(vec![template; 32]));

    id.resolve_addr(
        Some(SocketAddr::from((IpAddr::from_str("172.30.8.24")?, 0))),
        SocketAddr::from((IpAddr::from_str("172.30.8.24")?, 6379)),
        Duration::from_micros(2),
    )?;

    let event = channel.get_cm_event()?;
    println!("Event: {:?}", event.event_type());

    id.resolve_route(Duration::new(2, 0))?;

    let event = channel.get_cm_event()?;
    println!("Event: {:?}", event.event_type());

    let ctx = id.get_device_context().unwrap();

    let pd = ctx.alloc_pd()?;

    let cq = ctx.create_cq_builder().setup_cqe(128).build_ex()?;

    let mut qp_builder = pd.create_qp_builder();
    qp_builder
        .setup_max_send_wr(128)
        .setup_max_send_sge(16)
        .setup_max_recv_wr(128)
        .setup_max_recv_sge(16)
        .setup_send_cq(cq.clone())
        .setup_recv_cq(cq.clone());
    let mut qp = qp_builder.build_ex()?;
    println!("QP number is {}", qp.qp_number());

    let mut param = ConnectionParameter::default();
    param.setup_qp_number(qp.qp_number());
    id.connect(param)?;

    let event = channel.get_cm_event()?;
    println!("Event: {:?}", event.event_type());

    let attr = id.get_qp_attr(QueuePairState::Init)?;
    qp.modify(&attr)?;

    let attr = id.get_qp_attr(QueuePairState::ReadyToReceive)?;
    qp.modify(&attr)?;

    let attr = id.get_qp_attr(QueuePairState::ReadyToSend)?;
    qp.modify(&attr)?;

    id.establish()?;

    let rx_mr = unsafe {
        println!(
            "{:x}, {}",
            rx_buf.as_ptr() as usize,
            rx_buf.len() * size_of::<MemoryCommand>()
        );
        pd.reg_mr(
            rx_buf.as_ptr() as usize,
            rx_buf.len() * size_of::<MemoryCommand>(),
            AccessFlags::LocalWrite | AccessFlags::RemoteWrite | AccessFlags::RemoteRead,
        )
    }?;

    let tx_mr = unsafe {
        println!(
            "{:x}, {}",
            tx_buf.as_ptr() as usize,
            tx_buf.len() * size_of::<MemoryCommand>()
        );
        pd.reg_mr(
            tx_buf.as_ptr() as usize,
            tx_buf.len() * size_of::<MemoryCommand>(),
            AccessFlags::LocalWrite | AccessFlags::RemoteWrite | AccessFlags::RemoteRead,
        )
    }?;

    let mut recv_handle = qp.start_post_recv();
    let wr_handle = recv_handle.construct_wr(1);
    unsafe {
        println!(
            "{}, {:x}, {}",
            rx_mr.lkey(),
            rx_mr.get_ptr(),
            size_of::<MemoryCommand>() as u32
        );
        wr_handle.setup_sge(
            rx_mr.lkey(),
            rx_mr.get_ptr() as u64,
            size_of::<MemoryCommand>() as u32,
        );
    }
    recv_handle.post()?;

    tx_buf.get_mut(0).unwrap().addr = Net64::from_host(tx_mr.get_ptr() as u64);
    tx_buf.get_mut(0).unwrap().length = Net32::from_host(tx_mr.region_len() as u32);
    tx_buf.get_mut(0).unwrap().key = Net32::from_host(tx_mr.rkey());

    let mut send_handle = qp.start_post_send();
    let wr_handle = send_handle.construct_wr(2, WorkRequestFlags::Signaled);
    unsafe {
        println!(
            "{}, {:x}, {}",
            tx_mr.lkey(),
            tx_mr.get_ptr(),
            size_of::<MemoryCommand>() as u32
        );
        let send_handle = wr_handle.setup_send();
        send_handle.setup_sge(
            tx_mr.lkey(),
            tx_mr.get_ptr() as u64,
            size_of::<MemoryCommand>() as u32,
        );
    }
    send_handle.post()?;

    loop {
        match cq.start_poll() {
            Ok(mut poller) => {
                while let Some(wc) = poller.next() {
                    if wc.status() != WorkCompletionStatus::Success as u32 {
                        panic!(
                            "Failed status {:#?} ({}) for wr_id {}",
                            Into::<WorkCompletionStatus>::into(wc.status()),
                            wc.status(),
                            wc.wr_id()
                        );
                    }

                    println!("wr_id: {}, opcode: {}, byte_len: {}", wc.wr_id(), wc.opcode(), wc.byte_len());
                    println!("{}", rx_buf.get(0).unwrap());
                }
            }
            Err(_) => continue,
        };
    }

    Ok(())
}
