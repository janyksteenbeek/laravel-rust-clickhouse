fn main() {
    // A new migration file has to rebuild the crate, because `migrations!` embeds the directory.
    println!("cargo::rerun-if-changed=database/clickhouse");
}
