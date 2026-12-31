use librtmp2_server::config::{ServerConfig, config_apply_env, config_load, set_bind_port};
use librtmp2_server::logger;
use librtmp2_server::server::ServerApp;

use clap::Parser;

#[derive(Parser, Debug)]
#[command(name = "librtmp2-server", disable_help_flag = true)]
struct Cli {
    /// Config file path
    #[arg(short = 'c', default_value = ".env")]
    config: String,

    /// RTMP port (overrides config)
    #[arg(short = 'p')]
    rtmp_port: Option<u16>,

    /// HTTP port (overrides config)
    #[arg(short = 'w')]
    http_port: Option<u16>,

    /// Verbose (debug logging)
    #[arg(short = 'v')]
    verbose: bool,

    /// Show this help
    #[arg(short = 'h', long = "help", action = clap::ArgAction::Help)]
    help: Option<bool>,
}

fn run() -> Result<(), String> {
    let cli = Cli::parse();

    let mut config = if std::path::Path::new(&cli.config).is_file() {
        config_load(&cli.config)?
    } else {
        eprintln!("No config file at {}, using defaults", cli.config);
        ServerConfig {
            config_file: cli.config.clone(),
            ..Default::default()
        }
    };

    config_apply_env(&mut config)?;

    if let Some(port) = cli.rtmp_port {
        config.rtmp_bind = set_bind_port(&config.rtmp_bind, port);
    }
    if let Some(port) = cli.http_port {
        config.http_bind = set_bind_port(&config.http_bind, port);
    }

    if cli.verbose {
        config.log_level = 3;
    }

    logger::set_ip_display(config.ip_display());
    logger::init(config.log_level, &config.log_file);
    logger::bridge_librtmp2();

    let result = (|| -> Result<(), String> {
        let app = ServerApp::create(config)?;
        let rt = tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|e| format!("Failed to start async runtime: {e}"))?;
        rt.block_on(app.run())
    })();

    logger::close();
    result
}

fn main() {
    if let Err(e) = run() {
        eprintln!("{e}");
        std::process::exit(1);
    }
}
