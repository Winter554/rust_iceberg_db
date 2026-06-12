//! # rust_iceberg_db
//!
//! 基于 Apache Iceberg 的本地命令行数据库。

use rust_iceberg_db::core::db::DbContext;

#[tokio::main]
async fn main() {
    let warehouse_path = std::env::var("ICE_WAREHOUSE")
        .map(std::path::PathBuf::from)
        .or_else(|_| {
            std::env::var("HOME")
                .or_else(|_| std::env::var("USERPROFILE"))
                .map(|h| std::path::PathBuf::from(h).join("warehouse"))
        })
        .unwrap_or_else(|_| {
            std::env::current_dir()
                .map(|p| p.join("warehouse"))
                .unwrap_or_else(|_| std::path::PathBuf::from("warehouse"))
        });

    println!("Initializing database at: {}", warehouse_path.display());

    let ctx = match DbContext::new(&warehouse_path.to_string_lossy()).await {
        Ok(ctx) => ctx,
        Err(e) => {
            eprintln!("Failed to initialize database: {}", e);
            return;
        }
    };

    println!(
        "Iceberg DB v{} ready. Type SQL or \\q to quit.",
        env!("CARGO_PKG_VERSION")
    );
    rust_iceberg_db::cli::repl::run(ctx).await;
}
