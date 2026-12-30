//! Multi-user roles & privileges: engine-level enforcement (via
//! `execute_as_user`), durable `.roles` persistence across restart,
//! two-node manual replication of the catalog (WAL kind 33), wire
//! auth per role (SCRAM / MD5 / cleartext) and a gateway smoke test.

#![cfg(feature = "server")]

use std::net::SocketAddr;

use std::sync::Arc;

use std::time::Duration;

use tokio_postgres::{Client, NoTls};

use esuyo_tsdb::pg::{start as pg_start, AuthMode, PgConfig, ServerHandle};

use esuyo_tsdb::{Engine, Error, QueryResult};
mod crud;
mod grants;
mod malformed616;
mod rounds23;
mod rounds5;
mod schema_late;
mod wire_gateway;
use self::crud::pg_config;
use self::crud::rows_text;
use self::crud::seeded;
use self::crud::sqlstate;
use self::wire_gateway::connect_as;
