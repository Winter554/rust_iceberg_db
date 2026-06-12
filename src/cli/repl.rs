//! REPL 交互循环。
//!
//! 初始化 rustyline 编辑器，循环读取用户输入，分发到元命令或 SQL 执行。

use rustyline::error::ReadlineError;
use rustyline::{Config, DefaultEditor};

use crate::core::db::DbContext;
use crate::cli::meta;

const HISTORY_FILE: &str = ".iceberg_db_history";

/// 启动 REPL 主循环。
pub async fn run(ctx: DbContext) {
    let config = Config::builder()
        .history_ignore_space(true)
        .build();

    let mut rl = match DefaultEditor::with_config(config) {
        Ok(editor) => editor,
        Err(e) => {
            eprintln!("Failed to initialize line editor: {}", e);
            return;
        }
    };

    // 加载历史命令
    let _ = rl.load_history(HISTORY_FILE);

    loop {
        let readline = rl.readline("iceberg> ");
        match readline {
            Ok(line) => {
                let line = line.trim().to_string();

                if line.is_empty() {
                    continue;
                }

                // 处理反斜杠元命令
                if line.starts_with('\\') {
                    let quit = meta::handle(&ctx, &line).await;
                    let _ = rl.add_history_entry(&line);
                    if quit { break; }
                    continue;
                }

                // 处理 help 关键字
                if line.eq_ignore_ascii_case("help") {
                    meta::print_help();
                    let _ = rl.add_history_entry(&line);
                    continue;
                }

                // 处理 exit/quit 关键字
                if line.eq_ignore_ascii_case("exit") || line.eq_ignore_ascii_case("quit") {
                    println!("Bye!");
                    break;
                }

                // 执行 SQL
                let _ = rl.add_history_entry(&line);
                match crate::sql::execute(&ctx, &line).await {
                    Ok(result) => println!("{}", result),
                    Err(e) => eprintln!("Error: {}", e),
                }
            }
            Err(ReadlineError::Interrupted) => {
                println!("^C");
                continue;
            }
            Err(ReadlineError::Eof) => {
                println!("Bye!");
                break;
            }
            Err(err) => {
                eprintln!("Error: {:?}", err);
                break;
            }
        }
    }

    // 保存历史命令
    let _ = rl.save_history(HISTORY_FILE);
}
