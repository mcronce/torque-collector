use core::future;

use actix_web::body::MessageBody;
use actix_web::dev::{Payload, ServiceRequest, ServiceResponse};
use actix_web::middleware;
use actix_web::web;
use actix_web::App;
use actix_web::FromRequest;
use actix_web::HttpResponse;
use actix_web::HttpServer;
use actix_web_httpauth::extractors::AuthenticationError;
use actix_web_httpauth::extractors::basic::BasicAuth;
use actix_web_httpauth::headers::www_authenticate::basic::Basic;
use anyhow::Context as _;
use camino::Utf8PathBuf;
use clap::Parser;
use compact_str::CompactString;
use dav_server::actix::DavRequest;
use dav_server::actix::DavResponse;
use dav_server::fakels::FakeLs;
use dav_server::DavConfig;
use dav_server::DavHandler;
use tracing::error;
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
	influxdb: Url,
	#[clap(env, long)]
	username: Option<CompactString>,
	#[clap(env, long)]
	password: Option<CompactString>,
}

#[derive(Debug, Clone)]
struct Credentials {
	username: CompactString,
	password: CompactString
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

#[inline]
async fn authorize_request(req: ServiceRequest, next: middleware::Next<impl MessageBody + 'static>) -> Result<ServiceResponse<impl MessageBody>, actix_web::Error> {
	let Some(Some(creds)) = req.app_data::<Option<Credentials>>() else {
		return next.call(req).await.map(|res| res.map_into_left_body());
	};

	let Ok(auth) = BasicAuth::from_request(req.parts().0, &mut Payload::None).await else {
		return Ok(req.error_response(AuthenticationError::new(Basic::with_realm("collector"))).map_into_right_body());
	};

	if auth.user_id() == creds.username && auth.password() == Some(creds.password.as_ref()) {
		next.call(req).await.map(|res| res.map_into_left_body())
	} else {
		Ok(req.error_response(AuthenticationError::new(Basic::with_realm("collector"))).map_into_right_body())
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

	let creds = match (config.username, config.password) {
		(Some(username), Some(password)) => Some(Credentials { username, password }),
		(None, None) => None,
		(Some(_), None) | (None, Some(_)) => {
			error!("To require BASIC auth, both username and password must be supplied");
			return;
		}
	};

	let fs = Filesystem::new(config.root, config.influxdb).context("Failed to initialize filesystem back-end").unwrap();

	let dav = DavHandler::builder()
		.filesystem(fs)
		.locksystem(FakeLs::new())
		.build_handler();

	let server = HttpServer::new(move || App::new()
		.wrap(middleware::Logger::default())
		.wrap(middleware::Compress::default())
		.route("/r", web::get().to(readiness))
		.service(web::resource("/{tail:.*}").to(dav_handler)
			.wrap(middleware::from_fn(authorize_request))
			.app_data(creds.clone())
			.app_data(web::Data::new(dav.clone()))
		)
	);
	server
		.shutdown_timeout(10)
		.bind(&format!("0.0.0.0:{}", config.port))
		.unwrap()
		.run()
		.await
		.unwrap();
}
