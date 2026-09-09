use std::mem::size_of;

fn main() {
    println!("=== inline public handle/type layouts ===");
    println!("These sizes exclude slot storage, heap allocations, and process memory.");
    println!(
        "safe::Endpoint<u64, u64>: {} bytes",
        size_of::<xslot::safe::Endpoint<u64, u64>>()
    );
    println!(
        "fast::Endpoint<u64, u64>: {} bytes",
        size_of::<xslot::fast::Endpoint<u64, u64>>()
    );
    println!(
        "rcu::Writer<u64>: {} bytes",
        size_of::<xslot::rcu::Writer<u64>>()
    );
    println!(
        "rcu::Reader<u64>: {} bytes",
        size_of::<xslot::rcu::Reader<u64>>()
    );
}
