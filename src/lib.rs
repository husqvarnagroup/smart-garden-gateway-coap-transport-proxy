#![forbid(unsafe_code)]

// SPDX-FileCopyrightText: GARDENA GmbH
//
// SPDX-License-Identifier: GPL-3.0-or-later

use ::coap::Server as CoapServer;
use anyhow::Context;
use clap::Parser;
use coap_client::{ClientOptions, TokioClient, Transport};
use coap_lite::{CoapRequest as Request, CoapResponse as Response};
use once_cell::unsync::OnceCell;
use std::net::SocketAddr;
use tokio::task::LocalSet;

mod coap;
mod wakaama;

use crate::coap::Server as ServerState;

/// see <https://confluence-husqvarna.riada.se/x/grGqC>
const SERVER_BIND_ADDRESS: &str = "[::]:20024";
const CLIENT_BIND_ADDRESS: &str = "[::]:20025";

#[derive(Parser, Default)]
#[command(version, about, long_about = None)]
pub struct Args {
    /// Disable the Nagle algorithm
    #[arg(long)]
    tcp_nodelay: bool,
}

fn parse_args(args: &[String]) -> Args {
    Args::parse_from(args)
}

thread_local! {
    static SERVER_STATE: OnceCell<&'static ServerState> = const { OnceCell::new() };
}

async fn handle_request(request: Request<SocketAddr>) -> Option<Response> {
    // We could have made this simpler if the coap crate didn't require the handler to implement the
    // Send trait.
    let server_state = SERVER_STATE.with(|s| *s.get().unwrap());
    // add device id for logging
    let device = match request.source {
        Some(SocketAddr::V6(addr)) => wakaama::get_device_id(*addr.ip())
            .await
            .unwrap_or_default()
            .unwrap_or_else(|| "unknown".to_string()),
        _ => "unknown".to_string(),
    };
    Some(ServerState::handle_request(server_state, request, &device).await)
}

/// Run the CoAP transport proxy server.
///
/// # Errors
///
/// Will return `Err` if the server could not be started, e.g. when the port is already in use.
async fn run_proxy(args: Args) -> Result<(), std::io::Error> {
    let local = LocalSet::new();
    local
        .run_until(async move {
            let client_options = ClientOptions::default();
            let coap_client =
                TokioClient::new(Transport::Udp, CLIENT_BIND_ADDRESS, &client_options).await?;
            let _ = SERVER_STATE.with(|s| s.set(ServerState::new(coap_client, args.tcp_nodelay)));

            let mut server = CoapServer::new(SERVER_BIND_ADDRESS)?;
            tracing::info!("Server running on {SERVER_BIND_ADDRESS}.");

            server.run(handle_request).await
        })
        .await
}

/// We are parsing the command-line arguments here and not `in main()`. This will
/// enable the possible future implementation of a multi-call binary with multiple
/// of our Rust services.
pub async fn run(args: &[String]) -> anyhow::Result<()> {
    let args = parse_args(args);

    gardenalog::init_tracing();

    let result = run_proxy(args).await;

    if let Err(error) = &result {
        tracing::error!(?error, "Error running server.");
    }

    result.context("Error running server.")
}

#[cfg(test)]
mod tests {
    use super::parse_args;

    #[test]
    fn parse_args_reads_tcp_nodelay_switch() {
        let args = parse_args(&[
            "coap-transport-proxy".to_string(),
            "--tcp-nodelay".to_string(),
        ]);
        assert!(args.tcp_nodelay);
    }
}
