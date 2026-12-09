cfg_core! {
    use crate::EncryptionConfig;
}

use super::DbType;
use crate::{Database, Result};

#[cfg(any(feature = "remote", feature = "sync"))]
pub use crate::database::EncryptionContext;

/// A builder for [`Database`]. This struct can be used to build
/// all variants of [`Database`]. These variants include:
///
/// - `new_local`/`Local` which means a `Database` that is just a local libsql database
///     it does no networking and does not connect to any remote database.
/// - `new_remote_replica`/`RemoteReplica` creates an embedded replica database that will be able
///     to sync from the remote url and delegate writes to the remote primary.
/// - `new_synced_database`/`SyncedDatabase` creates a database that can be written offline and
///     synced to a remote server.
/// - `new_local_replica`/`LocalReplica` creates an embedded replica similar to the remote version
///     except you must use `Database::sync_frames` to sync with the remote. This version also
///     includes the ability to delegate writes to a remote primary.
/// - `new_remote`/`Remote` creates a database that does not create anything locally but will
///     instead run all queries on the remote database. This is essentially the pure HTTP api.
///
/// # Note
///
/// Embedded replicas require a clean database (no database file) or a previously synced database or else it will
/// throw an error to prevent any misuse. To work around this error a user can delete the database
/// and let it resync and create the wal_index metadata file.
pub struct Builder<T = ()> {
    inner: T,
}

impl Builder<()> {
    cfg_core! {
        /// Create a new local database.
        pub fn new_local(path: impl AsRef<std::path::Path>) -> Builder<Local> {
            Builder {
                inner: Local {
                    path: path.as_ref().to_path_buf(),
                    flags: crate::OpenFlags::default(),
                    encryption_config: None,
                    skip_safety_assert: false,
                },
            }
        }
    }

    cfg_replication! {
        /// Create a new remote embedded replica.
        pub fn new_remote_replica(
            path: impl AsRef<std::path::Path>,
            url: String,
            auth_token: String,
        ) -> Builder<RemoteReplica> {
            Builder {
                inner: RemoteReplica {
                    path: path.as_ref().to_path_buf(),
                    remote: Remote {
                        url,
                        auth_token,
                        connector: None,
                        version: None,
                        namespace: None,
                        #[cfg(any(feature = "remote", feature = "sync"))]
                        remote_encryption: None,
                        #[cfg(feature = "remote")]
                        http: Default::default(),
                    },
                    encryption_config: None,
                    read_your_writes: true,
                    sync_interval: None,
                    http_request_callback: None,
                    skip_safety_assert: false,
                    #[cfg(feature = "sync")]
                    sync_protocol: Default::default(),
                    #[cfg(feature = "sync")]
                    remote_encryption: None
                },
            }
        }

        /// Create a new local replica.
        pub fn new_local_replica(path: impl AsRef<std::path::Path>) -> Builder<LocalReplica> {
            Builder {
                inner: LocalReplica {
                    path: path.as_ref().to_path_buf(),
                    flags: crate::OpenFlags::default(),
                    remote: None,
                    encryption_config: None,
                    http_request_callback: None
                },
            }
        }
    }

    cfg_sync! {
        /// Create a database that can be written offline and synced to a remote server.
        pub fn new_synced_database(
            path: impl AsRef<std::path::Path>,
            url: String,
            auth_token: String,
        ) -> Builder<SyncedDatabase> {
            Builder {
                inner: SyncedDatabase {
                    path: path.as_ref().to_path_buf(),
                    flags: crate::OpenFlags::default(),
                    remote: Remote {
                        url,
                        auth_token,
                        connector: None,
                        version: None,
                        namespace: None,
                        remote_encryption: None,
                        #[cfg(feature = "remote")]
                        http: Default::default(),
                    },
                    connector: None,
                    read_your_writes: true,
                    remote_writes: false,
                    push_batch_size: 0,
                    sync_interval: None,
                    remote_encryption: None,
                },
            }
        }
    }

    cfg_remote! {
        /// Create a new remote database.
        pub fn new_remote(url: String, auth_token: String) -> Builder<Remote> {
            Builder {
                inner: Remote {
                    url,
                    auth_token,
                    connector: None,
                    version: None,
                    namespace: None,
                    remote_encryption: None,
                    http: crate::hrana::hyper::HttpClientOptions::remote(),
                },
            }
        }
    }
}

cfg_replication_or_remote_or_sync! {
    /// Remote configuration type used in [`Builder`].
    pub struct Remote {
        url: String,
        auth_token: String,
        connector: Option<crate::util::ConnectorService>,
        version: Option<String>,
        namespace: Option<String>,
        #[cfg(any(feature = "remote", feature = "sync"))]
        remote_encryption: Option<EncryptionContext>,
        #[cfg(feature = "remote")]
        http: crate::hrana::hyper::HttpClientOptions,
    }
}

cfg_core! {
    /// Local database configuration type in [`Builder`].
    pub struct Local {
        path: std::path::PathBuf,
        flags: crate::OpenFlags,
        encryption_config: Option<EncryptionConfig>,
        skip_safety_assert: bool,
    }

    impl Builder<Local> {
        /// Set [`OpenFlags`] for this database.
        pub fn flags(mut self, flags: crate::OpenFlags) -> Builder<Local> {
            self.inner.flags = flags;
            self
        }

        /// Set an encryption config that will encrypt the local database.
        pub fn encryption_config(
            mut self,
            encryption_config: EncryptionConfig,
        ) -> Builder<Local> {
            self.inner.encryption_config = Some(encryption_config);
            self
        }

        /// Skip the saftey assert used to ensure that sqlite3 is configured correctly for the way
        /// that libsql uses the ffi code. By default, libsql will try to use the SERIALIZED
        /// threadsafe mode for sqlite3. This allows us to implement Send/Sync for all the types to
        /// allow them to move between threads safely. Due to the fact that sqlite3 has a global
        /// config this may conflict with other sqlite3 connections in the same process.
        ///
        /// Using this setting is very UNSAFE and you are expected to use the libsql in adherence
        /// with the sqlite3 threadsafe rules or else you WILL create undefined behavior. Use at
        /// your own risk.
        pub unsafe fn skip_safety_assert(mut self, skip: bool) -> Builder<Local> {
            self.inner.skip_safety_assert = skip;
            self
        }

        /// Build the local database.
        pub async fn build(self) -> Result<Database> {
            let db = if self.inner.path == std::path::Path::new(":memory:") {
                let db = if !self.inner.skip_safety_assert {
                    crate::local::Database::open(":memory:", crate::OpenFlags::default())?
                } else {
                    unsafe { crate::local::Database::open_raw(":memory:", crate::OpenFlags::default())? }
                };

                Database {
                    db_type: DbType::Memory { db } ,
                    max_write_replication_index: Default::default(),
                }
            } else {
                let path = self
                    .inner
                    .path
                    .to_str()
                    .ok_or(crate::Error::InvalidUTF8Path)?
                    .to_owned();

                Database {
                    db_type: DbType::File {
                        path,
                        flags: self.inner.flags,
                        encryption_config: self.inner.encryption_config,
                        skip_safety_assert: self.inner.skip_safety_assert
                    },
                    max_write_replication_index: Default::default(),
                }
            };

            Ok(db)
        }
    }
}

cfg_replication! {
    /// Remote replica configuration type in [`Builder`].
    pub struct RemoteReplica {
        path: std::path::PathBuf,
        remote: Remote,
        encryption_config: Option<EncryptionConfig>,
        read_your_writes: bool,
        sync_interval: Option<std::time::Duration>,
        http_request_callback: Option<crate::util::HttpRequestCallback>,
        skip_safety_assert: bool,
        #[cfg(feature = "sync")]
        sync_protocol: super::SyncProtocol,
        #[cfg(feature = "sync")]
        remote_encryption: Option<EncryptionContext>,
    }

    /// Local replica configuration type in [`Builder`].
    pub struct LocalReplica {
        path: std::path::PathBuf,
        flags: crate::OpenFlags,
        remote: Option<Remote>,
        encryption_config: Option<EncryptionConfig>,
        http_request_callback: Option<crate::util::HttpRequestCallback>,
    }

    impl Builder<RemoteReplica> {
        /// Provide a custom http connector that will be used to create http connections.
        pub fn connector<C>(mut self, connector: C) -> Builder<RemoteReplica>
        where
            C: tower::Service<http::Uri> + Send + Clone + Sync + 'static,
            C::Response: crate::util::Socket,
            C::Future: Send + 'static,
            C::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
        {
            self.inner.remote = self.inner.remote.connector(connector);
            self
        }

        /// Set an encryption key that will encrypt the local database.
        pub fn encryption_config(
            mut self,
            encryption_config: EncryptionConfig,
        ) -> Builder<RemoteReplica> {
            self.inner.encryption_config = Some(encryption_config.into());
            self
        }

        /// Set whether you want writes to be visible locally before the write query returns. This
        /// means that you will be able to read your own writes if this is set to `true`.
        ///
        /// # Default
        ///
        /// This defaults to `true`.
        pub fn read_your_writes(mut self, read_your_writes: bool) -> Builder<RemoteReplica> {
            self.inner.read_your_writes = read_your_writes;
            self
        }

        /// Set the duration at which the replicator will automatically call `sync` in the
        /// background. The sync will continue for the duration that the resulted `Database`
        /// type is alive for, once it is dropped the background task will get dropped and stop.
        pub fn sync_interval(mut self, duration: std::time::Duration) -> Builder<RemoteReplica> {
            self.inner.sync_interval = Some(duration);
            self
        }

        /// Set the duration at which the replicator will automatically call `sync` in the
        /// background. The sync will continue for the duration that the resulted `Database`
        /// type is alive for, once it is dropped the background task will get dropped and stop.
        #[cfg(feature = "sync")]
        pub fn sync_protocol(mut self, protocol: super::SyncProtocol) -> Builder<RemoteReplica> {
            self.inner.sync_protocol = protocol;
            self
        }

        /// Set the encryption context if the database is encrypted in remote server.
        #[cfg(feature = "sync")]
        pub fn remote_encryption(mut self, encryption_context: EncryptionContext) -> Builder<RemoteReplica> {
            self.inner.remote_encryption = Some(encryption_context);
            self
        }

        pub fn http_request_callback<F>(mut self, f: F) -> Builder<RemoteReplica>
        where
            F: Fn(&mut http::Request<()>) + Send + Sync + 'static
        {
            self.inner.http_request_callback = Some(std::sync::Arc::new(f));
            self

        }

        /// Set the namespace that will be communicated to remote replica in the http header.
        pub fn namespace(mut self, namespace: impl Into<String>) -> Builder<RemoteReplica>
        {
            self.inner.remote.namespace = Some(namespace.into());
            self
        }

        #[doc(hidden)]
        pub fn version(mut self, version: String) -> Builder<RemoteReplica> {
            self.inner.remote = self.inner.remote.version(version);
            self
        }

        /// Skip the safety assert used to ensure that sqlite3 is configured correctly for the way
        /// that libsql uses the ffi code. By default, libsql will try to use the SERIALIZED
        /// threadsafe mode for sqlite3. This allows us to implement Send/Sync for all the types to
        /// allow them to move between threads safely. Due to the fact that sqlite3 has a global
        /// config this may conflict with other sqlite3 connections in the same process.
        ///
        /// Using this setting is very UNSAFE and you are expected to use the libsql in adherence
        /// with the sqlite3 threadsafe rules or else you WILL create undefined behavior. Use at
        /// your own risk.
        pub unsafe fn skip_safety_assert(mut self, skip: bool) -> Builder<RemoteReplica> {
            self.inner.skip_safety_assert = skip;
            self
        }

        /// Build the remote embedded replica database.
        pub async fn build(self) -> Result<Database> {
            let RemoteReplica {
                path,
                remote:
                    Remote {
                        url,
                        auth_token,
                        connector,
                        version,
                        namespace,
                        ..
                    },
                encryption_config,
                read_your_writes,
                sync_interval,
                http_request_callback,
                skip_safety_assert,
                #[cfg(feature = "sync")]
                sync_protocol,
                #[cfg(feature = "sync")]
                remote_encryption,
            } = self.inner;

            let connector = if let Some(connector) = connector {
                connector
            } else {
                let https = super::connector()?;
                use tower::ServiceExt;

                let svc = https
                    .map_err(|e| e.into())
                    .map_response(|s| Box::new(s) as Box<dyn crate::util::Socket>);

                crate::util::ConnectorService::new(svc)
            };

            #[cfg(feature = "sync")]
            {
                use super::SyncProtocol;
                match sync_protocol {
                    p @ (SyncProtocol::Auto | SyncProtocol::V2) => {
                        tracing::trace!("Probing for sync protocol version for {}", url);
                        let client = hyper::client::Client::builder()
                            .build::<_, hyper::Body>(connector.clone());

                        let prefix = if url.starts_with("libsql://") {
                            url.replacen("libsql://", "https://", 1)
                        } else {
                            url.to_string()
                        };
                        let req = http::Request::get(format!("{prefix}/info"))
                            .header("Authorization", format!("Bearer {}", auth_token));

                        let req = if let Some(ref remote_encryption) = remote_encryption {
                            req.header("x-turso-encryption-key", remote_encryption.key.as_string())
                        } else {
                            req
                        };
                        let req = req.body(hyper::Body::empty()).unwrap();

                        let res = client
                            .request(req)
                            .await
                            .map_err(|err| crate::Error::Sync(err.into()))?;

                        tracing::trace!("Probe for sync protocol version for {} returned status {}", url, res.status());

                        if res.status() == http::StatusCode::UNAUTHORIZED {
                            return Err(crate::Error::Sync("Unauthorized".into()));
                        }

                        if matches!(p, SyncProtocol::V2) {
                            if !res.status().is_success() {
                                let status = res.status();
                                let body_bytes = hyper::body::to_bytes(res.into_body())
                                    .await
                                    .map_err(|err| crate::Error::Sync(err.into()))?;
                                let error_message = String::from_utf8_lossy(&body_bytes);
                                return Err(crate::Error::Sync(format!("HTTP error {}: {}", status, error_message).into()));
                            }
                        }

                        if res.status().is_success() {
                            tracing::trace!("Using sync protocol v2 for {}", url);
                            let mut builder = Builder::new_synced_database(path, url, auth_token)
                                .connector(connector)
                                .remote_writes(true)
                                .read_your_writes(read_your_writes);

                            if let Some(encryption) = remote_encryption {
                                builder = builder.remote_encryption(encryption);
                            }

                            let builder = if let Some(sync_interval) = sync_interval {
                                builder.sync_interval(sync_interval)
                            } else {
                                builder
                            };

                            return builder.build().await;
                        }
                        tracing::trace!("Using sync protocol v1 for {} based on probe results", url);
                    }
                    SyncProtocol::V1 => {
                        tracing::trace!("Using sync protocol v1 for {}", url);
                    }
                }
            }

            let path = path.to_str().ok_or(crate::Error::InvalidUTF8Path)?.to_owned();

            let db = if !skip_safety_assert {
                crate::local::Database::open_http_sync_internal(
                    connector,
                    path,
                    url,
                    auth_token,
                    version,
                    read_your_writes,
                    encryption_config.clone(),
                    sync_interval,
                    http_request_callback,
                    namespace,
                )
                .await?
            } else {
                // SAFETY: this can only be enabled via the unsafe config function
                // `skip_safety_assert`.
                unsafe  {
                    crate::local::Database::open_http_sync_internal2(
                        connector,
                        path,
                        url,
                        auth_token,
                        version,
                        read_your_writes,
                        encryption_config.clone(),
                        sync_interval,
                        http_request_callback,
                        namespace,
                    )
                    .await?
                }

            };


            Ok(Database {
                db_type: DbType::Sync {
                    db,
                    encryption_config,
                },
                max_write_replication_index: Default::default(),
            })
        }
    }

    impl Builder<LocalReplica> {
        /// Set [`OpenFlags`] for this database.
        pub fn flags(mut self, flags: crate::OpenFlags) -> Builder<LocalReplica> {
            self.inner.flags = flags;
            self
        }

        pub fn http_request_callback<F>(mut self, f: F) -> Builder<LocalReplica>
        where
            F: Fn(&mut http::Request<()>) + Send + Sync + 'static
        {
            self.inner.http_request_callback = Some(std::sync::Arc::new(f));
            self

        }

        /// Build the local embedded replica database.
        pub async fn build(self) -> Result<Database> {
            let LocalReplica {
                path,
                flags,
                remote,
                encryption_config,
                http_request_callback
            } = self.inner;

            let path = path.to_str().ok_or(crate::Error::InvalidUTF8Path)?.to_owned();

            let db = if let Some(Remote {
                url,
                auth_token,
                connector,
                version,
                namespace,
                ..
            }) = remote
            {
                let connector = if let Some(connector) = connector {
                    connector
                } else {
                    let https = super::connector()?;
                    use tower::ServiceExt;

                    let svc = https
                        .map_err(|e| e.into())
                        .map_response(|s| Box::new(s) as Box<dyn crate::util::Socket>);

                    crate::util::ConnectorService::new(svc)
                };

                crate::local::Database::open_local_sync_remote_writes(
                    connector,
                    path,
                    url,
                    auth_token,
                    version,
                    flags,
                    encryption_config.clone(),
                    http_request_callback,
                    namespace,
                )
                .await?
            } else {
                crate::local::Database::open_local_sync(path, flags, encryption_config.clone()).await?
            };

            Ok(Database {
                db_type: DbType::Sync { db, encryption_config },
                max_write_replication_index: Default::default(),
            })
        }
    }
}

cfg_sync! {
    /// Remote replica configuration type in [`Builder`].
    pub struct SyncedDatabase {
        path: std::path::PathBuf,
        flags: crate::OpenFlags,
        remote: Remote,
        connector: Option<crate::util::ConnectorService>,
        remote_writes: bool,
        read_your_writes: bool,
        push_batch_size: u32,
        sync_interval: Option<std::time::Duration>,
        remote_encryption: Option<EncryptionContext>,
    }

    impl Builder<SyncedDatabase> {
        #[doc(hidden)]
        pub fn version(mut self, version: String) -> Builder<SyncedDatabase> {
            self.inner.remote = self.inner.remote.version(version);
            self
        }

        pub fn read_your_writes(mut self, v: bool) -> Builder<SyncedDatabase> {
            self.inner.read_your_writes = v;
            self
        }

        pub fn remote_writes(mut self, v: bool) -> Builder<SyncedDatabase> {
            self.inner.remote_writes = v;
            self
        }

        pub fn set_push_batch_size(mut self, v: u32) -> Builder<SyncedDatabase> {
            self.inner.push_batch_size = v;
            self
        }

        /// Set the duration at which the replicator will automatically call `sync` in the
        /// background. The sync will continue for the duration that the resulted `Database`
        /// type is alive for, once it is dropped the background task will get dropped and stop.
        pub fn sync_interval(mut self, duration: std::time::Duration) -> Builder<SyncedDatabase> {
            self.inner.sync_interval = Some(duration);
            self
        }

         /// Set the encryption context if the database is encrypted in remote server.
        pub fn remote_encryption(mut self, encryption_context: EncryptionContext) -> Builder<SyncedDatabase> {
            self.inner.remote_encryption = Some(encryption_context);
            self
        }

        /// Provide a custom http connector that will be used to create http connections.
        pub fn connector<C>(mut self, connector: C) -> Builder<SyncedDatabase>
        where
            C: tower::Service<http::Uri> + Send + Clone + Sync + 'static,
            C::Response: crate::util::Socket,
            C::Future: Send + 'static,
            C::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
        {
            self.inner.connector = Some(wrap_connector(connector));
            self
        }

        /// Build a connection to a local database that can be synced to remote server.
        pub async fn build(self) -> Result<Database> {
            use tracing::Instrument as _;

            let SyncedDatabase {
                path,
                flags,
                remote:
                    Remote {
                        url,
                        auth_token,
                        connector: _,
                        version: _,
                        namespace: _,
                        ..
                    },
                connector,
                remote_writes,
                read_your_writes,
                push_batch_size,
                sync_interval,
                remote_encryption,
            } = self.inner;

            let path = path.to_str().ok_or(crate::Error::InvalidUTF8Path)?.to_owned();

            let https = if let Some(connector) = connector {
                connector
            } else {
                wrap_connector(super::connector()?)
            };
            use tower::ServiceExt;

            let svc = https
                .map_err(|e| e.into())
                .map_response(|s| Box::new(s) as Box<dyn crate::util::Socket>);

            let connector = crate::util::ConnectorService::new(svc);

            let db = crate::local::Database::open_local_with_offline_writes(
                connector.clone(),
                path,
                flags,
                url.clone(),
                auth_token.clone(),
                remote_encryption.clone(),
            )
            .await?;

            if push_batch_size > 0 {
                db.sync_ctx.as_ref().unwrap().lock().await.set_push_batch_size(push_batch_size);
            }

            let mut bg_abort: Option<std::sync::Arc<crate::sync::DropAbort>> = None;


            if let Some(sync_interval) = sync_interval {
                let (cancel_tx, mut cancel_rx) = tokio::sync::oneshot::channel::<()>();

                let sync_span = tracing::debug_span!("sync_interval");
                let _enter = sync_span.enter();

                let sync_ctx = db.sync_ctx.as_ref().unwrap().clone();
                {
                    let mut ctx = sync_ctx.lock().await;
                    crate::sync::bootstrap_db(&mut ctx).await?;
                    tracing::debug!("finished bootstrap with sync interval");
                }

                // db.connect creates a local db file, so it is important that we always call
                // `bootstrap_db` (for synced dbs) before calling connect. Otherwise, the sync
                // protocol skips calling `export` endpoint causing slowdown in initial bootstrap.
                let conn = db.connect()?;

                tokio::spawn(
                    async move {
                        let mut interval = tokio::time::interval(sync_interval);

                        loop {
                            tokio::select! {
                                _ = &mut cancel_rx => break,
                                _ = interval.tick() => {
                                    tracing::debug!("trying to sync");

                                    let mut ctx = sync_ctx.lock().await;

                                    let result = if remote_writes {
                                        crate::sync::try_pull(&mut ctx, &conn).await
                                    } else {
                                        crate::sync::sync_offline(&mut ctx, &conn).await
                                    };

                                    if let Err(e) = result {
                                        tracing::error!("Error syncing database: {}", e);
                                    }
                                }
                            }
                        }
                    }
                    .instrument(tracing::debug_span!("sync interval thread")),
                );

                bg_abort.replace(std::sync::Arc::new(crate::sync::DropAbort(Some(cancel_tx))));
            }

            Ok(Database {
                db_type: DbType::Offline {
                    db,
                    remote_writes,
                    read_your_writes,
                    url,
                    auth_token,
                    connector,
                    _bg_abort: bg_abort,
                    #[cfg(feature = "sync")]
                    remote_encryption,
                },
                max_write_replication_index: Default::default(),
            })
        }
    }
}

cfg_remote! {
    impl Builder<Remote> {
        /// Provide a custom http connector that will be used to create http connections.
        pub fn connector<C>(mut self, connector: C) -> Builder<Remote>
        where
            C: tower::Service<http::Uri> + Send + Clone + Sync + 'static,
            C::Response: crate::util::Socket,
            C::Future: Send + 'static,
            C::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
        {
            self.inner = self.inner.connector(connector);
            self
        }

        #[doc(hidden)]
        pub fn version(mut self, version: String) -> Builder<Remote> {
            self.inner = self.inner.version(version);
            self
        }

        /// Set the namespace that will be communicated to the remote in the http header.
        pub fn namespace(mut self, namespace: impl Into<String>) -> Builder<Remote>
        {
            self.inner.namespace = Some(namespace.into());
            self
        }

        /// Set the encryption context if the database is encrypted in remote server.
        pub fn remote_encryption(mut self, encryption_context: EncryptionContext) -> Builder<Remote> {
            self.inner.remote_encryption = Some(encryption_context);
            self
        }

        /// How long the HTTP client keeps an idle connection to the server
        /// before closing it. Set it below the idle timeout of the server (or
        /// of the proxy in front of it), so the client does not reuse a
        /// connection the other side has already closed.
        ///
        /// Over HTTP/2 the one connection is closed when no request used it
        /// for this long, and the next request opens it again, with a TLS
        /// handshake: against a server that keeps idle connections for
        /// longer, raising this saves handshakes after quiet times.
        ///
        /// Default: 20 seconds.
        pub fn pool_idle_timeout(mut self, timeout: std::time::Duration) -> Builder<Remote> {
            self.inner.http.pool_idle_timeout = Some(timeout);
            self
        }

        /// How many idle connections to the server the HTTP client keeps.
        /// `0` closes every connection after its request, over HTTP/2 too:
        /// every request then opens a connection of its own, and nothing
        /// is shared. With any other value there is one HTTP/2 connection,
        /// kept until [`pool_idle_timeout`](Self::pool_idle_timeout).
        ///
        /// Default: as many as
        /// [`max_concurrent_requests`](Self::max_concurrent_requests).
        pub fn pool_max_idle_per_host(mut self, max_idle: usize) -> Builder<Remote> {
            self.inner.http.pool_max_idle_per_host = Some(max_idle);
            self
        }

        /// How many requests the database's connections have in flight at
        /// once; `0` for no limit. Requests over the limit wait their turn,
        /// first come first served, for up to
        /// [`acquire_timeout`](Self::acquire_timeout).
        ///
        /// A statement outside a transaction counts while its request is in
        /// flight. A transaction counts from its `BEGIN` until it is
        /// committed, rolled back or dropped, and rows read with
        /// `Connection::query_stream` until the last one is read or they are
        /// dropped, because those keep a stream, and with it a database
        /// connection, open on the server.
        ///
        /// So a task that holds a transaction, or rows from `query_stream`,
        /// and then needs a second slot (a statement on another connection,
        /// a second transaction) can find every slot held by tasks doing the
        /// same. None of them can go on: each waits until `acquire_timeout`
        /// and fails. Run the statements of a transaction on the
        /// transaction, and finish with streamed rows before the next
        /// statement, or keep the limit above the number of tasks that can
        /// do this at once.
        ///
        /// The limit keeps a burst from asking the server for more database
        /// connections than it allows (128 by default on libsql-server,
        /// after which it answers `429`) and, over HTTP/1.1, from opening
        /// one TCP connection per request: HTTP/1.1 carries one request at
        /// a time per connection. There it is a limit on requests, not on
        /// TCP connections: while its pool is cold, the HTTP client can
        /// open a few more connections than this. Over HTTP/2 (see
        /// [`http2`](Self::http2)) all requests share one connection, and
        /// the server's own limit on concurrent streams is respected too:
        /// requests over it wait on that connection.
        ///
        /// Default: 16.
        pub fn max_concurrent_requests(mut self, max: usize) -> Builder<Remote> {
            self.inner.http.max_concurrent_requests = Some(max);
            self
        }

        /// How long a request waits for its turn when
        /// [`max_concurrent_requests`](Self::max_concurrent_requests) are in
        /// flight, before it fails with an error for which
        /// `Error::is_acquire_timeout` is true.
        ///
        /// Default: 10 seconds.
        pub fn acquire_timeout(mut self, timeout: std::time::Duration) -> Builder<Remote> {
            self.inner.http.acquire_timeout = Some(timeout);
            self
        }

        /// How long the server may take to answer a request: from sending it
        /// to the end of its response or, for
        /// [`Connection::query_stream`](crate::Connection::query_stream), to
        /// the first rows. After that the request fails with an error for
        /// which `Error::is_request_timeout` is true.
        ///
        /// Without it a request whose TCP connection hangs would wait for
        /// ever, holding one of the
        /// [`max_concurrent_requests`](Self::max_concurrent_requests).
        ///
        /// A request that timed out is never sent again: the server may have
        /// run it, or may still. Outside a transaction that means a write
        /// may or may not have happened. Inside one, the transaction is
        /// given up, unless the request was its `COMMIT`, which may have
        /// arrived. The client tells the server to close the transaction's
        /// stream; if the request is still on its way and arrives later,
        /// the server cannot be told any more, and rolls the transaction
        /// back when the stream expires (after 10 seconds on libsql-server),
        /// holding its locks until then.
        ///
        /// Default: 30 seconds.
        pub fn request_timeout(mut self, timeout: std::time::Duration) -> Builder<Remote> {
            self.inner.http.request_timeout = Some(timeout);
            self
        }

        /// Whether a request that fails is sent a second time, when that
        /// cannot run a statement twice:
        ///
        /// - the server answered `429 Too Many Requests` to a request that
        ///   opens a stream (any statement outside a transaction, and a
        ///   transaction's `BEGIN`): it had no database connection for the
        ///   stream, so nothing ran. The retry goes out 100 ms later;
        /// - the request, or its response, was lost on the way (the TCP
        ///   connection failed), and it is a statement outside a transaction
        ///   that only reads;
        /// - an HTTP/2 server said that it did not process the request: it
        ///   reset the request's stream with `REFUSED_STREAM`, or it is
        ///   closing the connection with a `GOAWAY` that leaves the request
        ///   out. Any statement, inside a transaction too. The retry goes
        ///   out 100 ms later, on a new connection if the old one is
        ///   closing.
        ///
        /// Never sent again: a statement that writes and may have reached the
        /// server, and anything else inside a transaction.
        ///
        /// Default: `true`.
        pub fn retry(mut self, retry: bool) -> Builder<Remote> {
            self.inner.http.retry = retry;
            self
        }

        /// Whether to use HTTP/2 when the server offers it.
        ///
        /// Over HTTP/2 all the requests of the database share one TCP
        /// connection, however many are in flight; over HTTP/1.1 each
        /// request in flight needs a connection of its own, so a burst opens
        /// up to [`max_concurrent_requests`](Self::max_concurrent_requests)
        /// of them, each with its TLS handshake.
        ///
        /// It is off by default because one request at a time can be slower
        /// over HTTP/2: that depends on the server. Some write a response
        /// in two steps and hold the second until the first is
        /// acknowledged, which costs a round trip on some or all requests
        /// that HTTP/1.1 does not pay. Turn it on for a server that does
        /// not, or when requests mostly come in bursts, and measure.
        ///
        /// With `true` the client offers HTTP/2 in the TLS handshake (ALPN)
        /// and uses what the server picks: nothing changes for a server
        /// that only speaks HTTP/1.1. Without TLS (`http://`) there is no
        /// such negotiation and the client speaks HTTP/1.1, unless
        /// [`http2_prior_knowledge`](Self::http2_prior_knowledge) is set.
        ///
        /// What the server picked is decided on the first connection and
        /// shown by `Database::stats().http2`. Should a later connection
        /// pick differently, the request that opened it is sent again once
        /// the protocol has been decided anew (or fails, with
        /// [`retry(false)`](Self::retry)).
        ///
        /// On Linux the connections of a database with HTTP/2 also ask the
        /// kernel not to delay its acknowledgements (`TCP_QUICKACK`):
        /// without that, the servers described above cost 40 ms more on
        /// every request.
        ///
        /// With your own [`connector`](Self::connector), offering HTTP/2 is
        /// up to it: the client follows what the connection it returns says
        /// was negotiated (`Connected::negotiated_h2`).
        ///
        /// Default: `false`: HTTP/1.1, as upstream.
        pub fn http2(mut self, http2: bool) -> Builder<Remote> {
            self.inner.http.http2 = http2;
            self
        }

        /// Speak HTTP/2 from the first byte, without negotiating it: for a
        /// server known to accept that, also over plain TCP (`http://`,
        /// "h2c with prior knowledge"). A server that does not will fail
        /// every request. Goes before [`http2`](Self::http2). Over
        /// `https://` HTTP/2 is offered in the TLS handshake as well, and
        /// spoken whatever the server picks.
        ///
        /// Default: `false`.
        pub fn http2_prior_knowledge(mut self, prior_knowledge: bool) -> Builder<Remote> {
            self.inner.http.http2_prior_knowledge = prior_knowledge;
            self
        }

        /// How often to send an HTTP/2 `PING` on a connection with requests
        /// in flight, to find out that it died (a NAT or a proxy dropped it
        /// without a word) sooner than by a
        /// [`request_timeout`](Self::request_timeout); `Duration::ZERO` for
        /// no pings. If the answer does not arrive within
        /// [`http2_keep_alive_timeout`](Self::http2_keep_alive_timeout) the
        /// connection is closed, and its requests fail.
        ///
        /// Default: 30 seconds.
        pub fn http2_keep_alive_interval(mut self, interval: std::time::Duration) -> Builder<Remote> {
            self.inner.http.http2_keep_alive_interval = (!interval.is_zero()).then_some(interval);
            self
        }

        /// How long to wait for the answer to an HTTP/2 `PING`.
        ///
        /// Default: 10 seconds.
        pub fn http2_keep_alive_timeout(mut self, timeout: std::time::Duration) -> Builder<Remote> {
            self.inner.http.http2_keep_alive_timeout = timeout;
            self
        }

        /// Whether to send HTTP/2 `PING`s also while the connection has no
        /// request in flight.
        ///
        /// Off, because an idle connection is closed after
        /// [`pool_idle_timeout`](Self::pool_idle_timeout), 20 seconds by
        /// default, before a ping would be due; and servers may take pings
        /// with nothing in flight for abuse and close the connection.
        /// Turn it on together with a `pool_idle_timeout` longer than the
        /// ping interval, to keep one connection open through quiet times.
        ///
        /// Default: `false`.
        pub fn http2_keep_alive_while_idle(mut self, while_idle: bool) -> Builder<Remote> {
            self.inner.http.http2_keep_alive_while_idle = while_idle;
            self
        }

        /// Build the remote database client.
        pub async fn build(self) -> Result<Database> {
            let Remote {
                url,
                auth_token,
                connector,
                version,
                namespace,
                remote_encryption,
                http,
            } = self.inner;

            let connector = if let Some(connector) = connector {
                connector
            } else {
                // Prior knowledge over `https://` has to be offered in the
                // TLS handshake too: a server may refuse what was not.
                let https = super::remote_connector(http.http2 || http.http2_prior_knowledge)?;
                use tower::ServiceExt;

                let svc = https
                    .map_err(|e| e.into())
                    .map_response(|s| Box::new(s) as Box<dyn crate::util::Socket>);

                crate::util::ConnectorService::new(svc)
            };

            Ok(Database {
                db_type: DbType::Remote {
                    url,
                    auth_token,
                    sender: crate::hrana::hyper::HttpSender::with_options(
                        connector,
                        version.as_deref(),
                        namespace.as_deref(),
                        remote_encryption,
                        &http,
                    ),
                },
                max_write_replication_index: Default::default(),
            })
        }
    }
}

cfg_replication_or_remote_or_sync! {
    fn wrap_connector<C>(connector: C) -> crate::util::ConnectorService
    where
        C: tower::Service<http::Uri> + Send + Clone + Sync + 'static,
        C::Response: crate::util::Socket,
        C::Future: Send + 'static,
        C::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
    {
        use tower::ServiceExt;

        let svc = connector
            .map_err(|e| e.into())
            .map_response(|s| Box::new(s) as Box<dyn crate::util::Socket>);

        crate::util::ConnectorService::new(svc)
    }

    impl Remote {
        fn connector<C>(mut self, connector: C) -> Remote
        where
            C: tower::Service<http::Uri> + Send + Clone + Sync + 'static,
            C::Response: crate::util::Socket,
            C::Future: Send + 'static,
            C::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
        {
            self.connector = Some(wrap_connector(connector));
            self
        }

        fn version(mut self, version: String) -> Remote {
            self.version = Some(version);
            self
        }
    }
}

#[cfg(all(test, feature = "remote"))]
mod test {
    use super::Builder;
    use crate::hrana::hyper::Http2;
    use std::time::Duration;

    fn remote() -> Builder<super::Remote> {
        Builder::new_remote("http://db".to_string(), String::new())
    }

    #[test]
    fn a_remote_database_speaks_http1_unless_asked_for_http2() {
        let http = remote().inner.http;
        assert_eq!(http.http2_mode(), Http2::Upstream);

        let http = remote().http2(true).inner.http;
        assert_eq!(http.http2_mode(), Http2::Negotiate);
        assert_eq!(
            http.http2_keep_alive_interval,
            Some(Duration::from_secs(30))
        );
        assert_eq!(http.http2_keep_alive_timeout, Duration::from_secs(10));
        assert!(!http.http2_keep_alive_while_idle);
        // The rest is as it was.
        assert_eq!(http.max_concurrent_requests, Some(16));
        assert_eq!(http.pool_idle_timeout, Some(Duration::from_secs(20)));
        assert_eq!(http.request_timeout, Some(Duration::from_secs(30)));
    }

    #[test]
    fn the_http2_settings_reach_the_client() {
        let http = remote().http2(true).http2(false).inner.http;
        assert_eq!(http.http2_mode(), Http2::Upstream);

        // Prior knowledge goes before `http2`, in either order.
        let http = remote().http2(false).http2_prior_knowledge(true).inner.http;
        assert_eq!(http.http2_mode(), Http2::PriorKnowledge);
        let http = remote().http2_prior_knowledge(true).http2(false).inner.http;
        assert_eq!(http.http2_mode(), Http2::PriorKnowledge);

        let http = remote()
            .http2_keep_alive_interval(Duration::from_secs(5))
            .http2_keep_alive_timeout(Duration::from_secs(2))
            .http2_keep_alive_while_idle(true)
            .inner
            .http;
        assert_eq!(http.http2_keep_alive_interval, Some(Duration::from_secs(5)));
        assert_eq!(http.http2_keep_alive_timeout, Duration::from_secs(2));
        assert!(http.http2_keep_alive_while_idle);

        let http = remote()
            .http2_keep_alive_interval(Duration::ZERO)
            .inner
            .http;
        assert_eq!(http.http2_keep_alive_interval, None, "no pings");
    }

    /// The connector this crate builds offers HTTP/2 in the TLS handshake
    /// only when asked to.
    #[cfg(feature = "tls")]
    #[test]
    fn the_tls_connector_is_built_with_and_without_http2() {
        crate::database::remote_connector(true).unwrap();
        crate::database::remote_connector(false).unwrap();
    }

    /// The negotiation itself: a TLS server on the loopback interface, and
    /// the connector of a remote database, told to trust the server's
    /// certificate instead of the system's authorities.
    #[cfg(feature = "tls")]
    mod tls {
        use crate::hrana::fake::{batch, close, pipeline};
        use crate::{Builder, Database};
        use rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
        use std::convert::Infallible;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::sync::Arc;
        use std::time::Duration;

        /// Self-signed, for `localhost` and `127.0.0.1`, and its key.
        const CERTIFICATE: &[u8] = include_bytes!("test_tls/localhost.cert.der");
        const KEY: &[u8] = include_bytes!("test_tls/localhost.key.der");

        /// Starts a server that offers HTTP/2 in the TLS handshake, or does
        /// not, and answers every request after 20 ms. Returns its port and
        /// the count of the connections it accepted.
        fn server(offers_http2: bool) -> (u16, Arc<AtomicUsize>) {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.set_nonblocking(true).unwrap();
            let port = listener.local_addr().unwrap().port();
            let listener = tokio::net::TcpListener::from_std(listener).unwrap();
            let incoming = hyper::server::conn::AddrIncoming::from_listener(listener).unwrap();
            let acceptor = hyper_rustls::TlsAcceptor::builder()
                .with_single_cert(
                    vec![CertificateDer::from(CERTIFICATE.to_vec())],
                    PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(KEY.to_vec())),
                )
                .unwrap();
            let acceptor = if offers_http2 {
                acceptor.with_all_versions_alpn()
            } else {
                acceptor.with_http11_alpn()
            }
            .with_incoming(incoming);

            let connections = Arc::new(AtomicUsize::new(0));
            let accepted = connections.clone();
            let service = hyper::service::make_service_fn(move |_| {
                accepted.fetch_add(1, Ordering::SeqCst);
                async {
                    Ok::<_, Infallible>(hyper::service::service_fn(
                        |request: hyper::Request<hyper::Body>| async {
                            let _ = hyper::body::to_bytes(request.into_body()).await;
                            tokio::time::sleep(Duration::from_millis(20)).await;
                            let answer = pipeline(None, [batch(), close()]).to_string();
                            Ok::<_, Infallible>(hyper::Response::new(hyper::Body::from(answer)))
                        },
                    ))
                }
            });
            tokio::spawn(hyper::Server::builder(acceptor).serve(service));
            (port, connections)
        }

        /// A remote database at the server, with the connector `build`
        /// makes for `http2`, but for whom it trusts.
        async fn database(port: u16, http2: bool) -> Arc<Database> {
            let mut roots = rustls::RootCertStore::empty();
            roots
                .add(CertificateDer::from(CERTIFICATE.to_vec()))
                .unwrap();
            let config = rustls::ClientConfig::builder()
                .with_root_certificates(roots)
                .with_no_client_auth();
            let tls = hyper_rustls::HttpsConnectorBuilder::new().with_tls_config(config);
            let connector = crate::database::remote_connector_over(tls, http2);

            let db = Builder::new_remote(format!("https://127.0.0.1:{port}"), String::new())
                .connector(connector)
                .http2(http2)
                .build()
                .await
                .unwrap();
            Arc::new(db)
        }

        /// Runs `statements` statements at the same time, on a cold pool.
        async fn burst(db: &Arc<Database>, statements: usize) {
            let tasks: Vec<_> = (0..statements)
                .map(|_| {
                    let db = db.clone();
                    tokio::spawn(async move {
                        let conn = db.connect()?;
                        conn.execute("INSERT INTO t VALUES (1)", ()).await
                    })
                })
                .collect();
            for task in tasks {
                task.await.unwrap().unwrap();
            }
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn http2_is_negotiated_and_a_burst_shares_one_connection() {
            let (port, connections) = server(true);
            let db = database(port, true).await;

            burst(&db, 16).await;

            let stats = db.stats().unwrap();
            assert_eq!((stats.http2, stats.connects), (Some(true), 1), "{stats:?}");
            assert_eq!(connections.load(Ordering::SeqCst), 1);

            // And the database lets go of the connection when it is dropped.
            drop(db);
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn http1_is_spoken_to_a_server_that_does_not_offer_http2() {
            let (port, connections) = server(false);
            let db = database(port, true).await;

            burst(&db, 8).await;

            let stats = db.stats().unwrap();
            assert_eq!(stats.http2, Some(false), "{stats:?}");
            // The first connection, and those of the requests that waited
            // for it to tell what the server speaks.
            let connections = connections.load(Ordering::SeqCst);
            assert!((2..=8).contains(&connections), "{connections}");
            assert_eq!(stats.connects, connections as u64);
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
        async fn http2_is_not_offered_unless_asked_for() {
            let (port, connections) = server(true);
            let db = database(port, false).await;

            burst(&db, 8).await;

            let stats = db.stats().unwrap();
            assert_eq!(stats.http2, None, "{stats:?}");
            assert!(connections.load(Ordering::SeqCst) > 1);
        }
    }
}
