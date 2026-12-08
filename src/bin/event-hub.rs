use std::process::Command;

fn main() {
    eprintln!("aviso: 'event-hub' foi renomeado para 'nervature'; use o novo comando");

    let args: Vec<String> = std::env::args().skip(1).collect();
    let current = std::env::current_exe().expect("resolvendo o executavel atual");
    let target = current.with_file_name("nervature");
    #[cfg(windows)]
    let target = target.with_extension("exe");

    let status = Command::new(target)
        .args(args)
        .status()
        .expect("executando nervature");

    std::process::exit(status.code().unwrap_or(1));
}
