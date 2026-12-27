//! The same between two machines, with plain blocking sockets: `rust-transport serve IP` on one and
//! `rust-transport to IP` on the other. UDP is bare here: nobody sends a lost packet again, and a message only counts if all of
//! its packets came.

use std::io::{BufReader, BufWriter, Read, Write};
use std::net::{TcpListener, TcpStream, UdpSocket};
use std::time::{Duration, Instant};

const SIZES: [usize; 4] = [200, 5_000, 450_000, 2_200_000];
const TIME: Duration = Duration::from_secs(4);
const TRIPS: usize = 2_000;
/// What fits into a packet of the network of a cloud: 9,001 bytes with its heads.
const PACKET: usize = 8_900;
const PORT: u16 = 7_500;

fn send(to: &mut impl Write, data: &[u8]) {
    to.write_all(&(data.len() as u64).to_le_bytes()).unwrap();
    to.write_all(data).unwrap();
}

fn receive(from: &mut impl Read) -> Option<Vec<u8>> {
    let mut size = [0; 8];
    from.read_exact(&mut size).ok()?;
    let mut data = vec![0; u64::from_le_bytes(size) as usize];
    from.read_exact(&mut data).ok()?;
    Some(data)
}

fn result(count: u64, begun: Instant) -> Vec<u8> {
    [count.to_le_bytes(), (begun.elapsed().as_micros() as u64).to_le_bytes()].concat()
}

fn show(what: &str, size: usize, sent: u64, said: &[u8], mut trips: Vec<Duration>) {
    let number = |at: usize| u64::from_le_bytes(said[at..at + 8].try_into().unwrap());
    let (count, seconds) = (number(0), number(8) as f64 / 1e6);
    trips.sort_unstable();
    let trip = |part: usize| trips.get(trips.len() * part / 100).map_or(f64::NAN, |trip| trip.as_secs_f64() * 1e6);
    println!(
        "{what:<8} {size:>8} bytes: {:>9.0} messages/s, {:>5.2} GB/s, {:>5.1}% lost, there and back {:>6.0} us (p50) {:>6.0} us (p99)",
        count as f64 / seconds,
        count as f64 * size as f64 / seconds / 1e9,
        100.0 * (1.0 - count as f64 / sent.max(1) as f64),
        trip(50),
        trip(99)
    );
}

fn accept(listener: &TcpListener) -> TcpStream {
    let stream = listener.accept().unwrap().0;
    stream.set_nodelay(true).unwrap();
    stream
}

pub fn serve(ip: &str) {
    let context = zmq::Context::new();
    let listener = TcpListener::bind((ip, PORT)).unwrap();
    let udp = UdpSocket::bind((ip, PORT + 3)).unwrap();
    for size in SIZES {
        // TCP: count, say it, and then answer.
        let stream = accept(&listener);
        let (mut read, mut write) = (BufReader::with_capacity(256 << 10, stream.try_clone().unwrap()), stream);
        receive(&mut read).unwrap();
        let (begun, mut count) = (Instant::now(), 1);
        while !receive(&mut read).unwrap().is_empty() {
            count += 1;
        }
        send(&mut write, &result(count, begun));
        while receive(&mut read).is_some() {
            send(&mut write, b"ok");
        }

        // The control connection says when a part begins and what came.
        let mut control = accept(&listener);
        let pull = context.socket(zmq::PULL).unwrap();
        pull.bind(&format!("tcp://{ip}:{}", PORT + 1)).unwrap();
        let reply = context.socket(zmq::REP).unwrap();
        reply.bind(&format!("tcp://{ip}:{}", PORT + 2)).unwrap();
        send(&mut control, b"go");
        pull.recv_msg(0).unwrap();
        let (begun, mut count) = (Instant::now(), 1);
        while !pull.recv_msg(0).unwrap().is_empty() {
            count += 1;
        }
        send(&mut control, &result(count, begun));
        for _ in 0..TRIPS {
            reply.recv_msg(0).unwrap();
            reply.send("ok", 0).unwrap();
        }
        receive(&mut control).unwrap();
        pull.unbind(&format!("tcp://{ip}:{}", PORT + 1)).unwrap();
        reply.unbind(&format!("tcp://{ip}:{}", PORT + 2)).unwrap();

        // UDP. Packets carry the number of their message.
        send(&mut control, b"go");
        let mut packet = vec![0; PACKET];
        let packets = size.div_ceil(PACKET - 8);
        udp.set_read_timeout(Some(Duration::from_millis(500))).unwrap();
        let (mut begun, mut last, mut count, mut message, mut came) = (None, Instant::now(), 0, u64::MAX, 0);
        loop {
            match udp.recv_from(&mut packet) {
                Ok(_) => {
                    begun.get_or_insert_with(Instant::now);
                    last = Instant::now();
                    let number = u64::from_le_bytes(packet[..8].try_into().unwrap());
                    if number != message {
                        (message, came) = (number, 0);
                    }
                    came += 1;
                    count += u64::from(came == packets);
                }
                Err(_) if begun.is_some() => break,
                Err(_) => {}
            }
        }
        let passed = last - begun.unwrap();
        send(&mut control, &[count.to_le_bytes(), (passed.as_micros() as u64).to_le_bytes()].concat());
        // Answer once a message is whole.
        control.set_nonblocking(true).unwrap();
        let mut came = 0;
        while control.read(&mut [0]).is_err() {
            if let Ok((_, from)) = udp.recv_from(&mut packet) {
                came += 1;
                if came == packets {
                    came = 0;
                    udp.send_to(b"ok", from).unwrap();
                }
            }
        }
    }
}

pub fn to(ip: &str) {
    let context = zmq::Context::new();
    let connect = || {
        let stream = TcpStream::connect((ip, PORT)).unwrap();
        stream.set_nodelay(true).unwrap();
        stream
    };
    for size in SIZES {
        let data = vec![7u8; size];
        let stream = connect();
        let mut read = BufReader::new(stream.try_clone().unwrap());
        let mut write = BufWriter::with_capacity(256 << 10, stream);
        let (begun, mut sent) = (Instant::now(), 0);
        while begun.elapsed() < TIME {
            send(&mut write, &data);
            sent += 1;
        }
        send(&mut write, b"");
        write.flush().unwrap();
        let said = receive(&mut read).unwrap();
        let trip = |_| {
            let begun = Instant::now();
            send(&mut write, &data);
            write.flush().unwrap();
            receive(&mut read).unwrap();
            begun.elapsed()
        };
        let trips = (0..TRIPS).map(trip).collect();
        show("tcp", size, sent, &said, trips);
        drop((read, write));

        let mut control = connect();
        receive(&mut control).unwrap();
        let push = context.socket(zmq::PUSH).unwrap();
        push.connect(&format!("tcp://{ip}:{}", PORT + 1)).unwrap();
        let ask = context.socket(zmq::REQ).unwrap();
        ask.connect(&format!("tcp://{ip}:{}", PORT + 2)).unwrap();
        let (begun, mut sent) = (Instant::now(), 0);
        while begun.elapsed() < TIME {
            push.send(&data, 0).unwrap();
            sent += 1;
        }
        push.send("", 0).unwrap();
        let said = receive(&mut control).unwrap();
        let trip = |_| {
            let begun = Instant::now();
            ask.send(&data, 0).unwrap();
            ask.recv_msg(0).unwrap();
            begun.elapsed()
        };
        let trips = (0..TRIPS).map(trip).collect();
        show("zeromq", size, sent, &said, trips);
        send(&mut control, b"done");

        receive(&mut control).unwrap();
        let udp = UdpSocket::bind("0.0.0.0:0").unwrap();
        udp.connect((ip, PORT + 3)).unwrap();
        udp.set_read_timeout(Some(Duration::from_millis(200))).unwrap();
        let mut packet = vec![7; PACKET];
        let mut message = |number: u64| {
            packet[..8].copy_from_slice(&number.to_le_bytes());
            let mut left = size;
            while left > 0 {
                let part = left.min(PACKET - 8);
                let _ = udp.send(&packet[..part + 8]);
                left -= part;
            }
        };
        let (begun, mut sent) = (Instant::now(), 0);
        while begun.elapsed() < TIME {
            message(sent);
            sent += 1;
        }
        let said = receive(&mut control).unwrap();
        let mut trips = Vec::new();
        for number in 0..TRIPS as u64 {
            let begun = Instant::now();
            message(number);
            if udp.recv(&mut [0; 8]).is_err() {
                // Something was lost, and the other side counts wrong from here on.
                break;
            }
            trips.push(begun.elapsed());
        }
        show("udp", size, sent, &said, trips);
        control.write_all(&[0]).unwrap();
        std::thread::sleep(Duration::from_millis(700));
    }
}
