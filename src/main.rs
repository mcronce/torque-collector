use core::future;

use actix_web::middleware;
use actix_web::web;
use actix_web::App;
use actix_web::HttpResponse;
use actix_web::HttpServer;
use anyhow::Context as _;
use camino::Utf8PathBuf;
use clap::Parser;
use dav_server::actix::DavRequest;
use dav_server::actix::DavResponse;
use dav_server::fakels::FakeLs;
use dav_server::DavConfig;
use dav_server::DavHandler;
use url::Url;

mod csv;
mod fs;
mod metric;
use fs::Filesystem;

#[derive(Debug, Parser)]
struct Config {
	#[clap(env, long, default_value_t = 80)]
	port: u16,
	#[clap(env, long, default_value = "/data")]
	root: Utf8PathBuf,
	#[clap(env, long)]
	influxdb: Url
}

#[inline]
fn liveness() -> future::Ready<HttpResponse> {
	future::ready(HttpResponse::Ok().body(""))
}

#[inline]
fn readiness() -> future::Ready<HttpResponse> {
	future::ready(HttpResponse::Ok().body(""))
}

pub async fn dav_handler(req: DavRequest, dav: web::Data<DavHandler>) -> DavResponse {
	match req.prefix() {
		Some(prefix) => {
			let config = DavConfig::new().strip_prefix(prefix);
			dav.handle_with(config, req.request).await.into()
		},
		None => dav.handle(req.request).await.into()
	}
}

#[actix_web::main]
async fn main() {
	let config = Config::parse();
	tracing_subscriber::fmt()
		.with_env_filter(tracing_subscriber::EnvFilter::from_default_env())
		.with_span_events(tracing_subscriber::fmt::format::FmtSpan::CLOSE)
		.compact()
		.init();

	let fs = Filesystem::new(config.root, config.influxdb).context("Failed to initialize filesystem back-end").unwrap();

	let dav = DavHandler::builder()
		.filesystem(fs)
		.locksystem(FakeLs::new())
		.build_handler();

	let server = HttpServer::new(move || App::new()
		.wrap(middleware::Logger::default())
		.wrap(middleware::Compress::default())
		.route("/l", web::get().to(liveness))
		.route("/r", web::get().to(readiness))
		.app_data(web::Data::new(dav.clone()))
		.service(web::resource("/{tail:.*}").to(dav_handler))
	);
	server
		.shutdown_timeout(10)
		.bind(&format!("0.0.0.0:{}", config.port))
		.unwrap()
		.run()
		.await
		.unwrap();
}
